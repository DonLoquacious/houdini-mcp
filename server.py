import hou
import json
import threading
import socket
import time
import requests
import tempfile
import traceback
import os
import shutil
import sys
# Qt binding: Houdini 21 ships PySide6; older Houdinis shipped PySide2.
# Try the newer binding first, fall back to the older one.
try:
    from PySide6 import QtWidgets, QtCore
except ImportError:
    from PySide2 import QtWidgets, QtCore
import io
from contextlib import redirect_stdout, redirect_stderr
import base64 # Added for encoding

# Imports for OPUS import
import zipfile
from urllib.parse import urlparse
import uuid # For unique temp dirs and file processing

# --- NEW: Import render functions --- 
# try:
from .HoudiniMCPRender import *
# HMCPLib = HoudiniMCPRender # Alias for easier use
print("HoudiniMCPRender module loaded successfully.")
# except ImportError:
#     HMCPLib = None
#     print("Warning: HoudiniMCPRender.py not found or failed to import. Rendering tools will be unavailable.")
# ----------------------------------

# Info about the extension (optional metadata)
EXTENSION_NAME = "Houdini MCP"
EXTENSION_VERSION = (0, 1)
EXTENSION_DESCRIPTION = "Connect Houdini to Claude via MCP"

class HoudiniMCPServer:
    def __init__(self, host=None, port=None):
        # Env-var fallback so a second Houdini instance launched with
        # MCP_HOUDINI_PORT=9887 in its environment binds 9887 instead of
        # colliding with the first instance on 9877. Explicit args still
        # win for callers that want to override.
        self.host = host if host is not None else os.environ.get('MCP_HOUDINI_HOST', 'localhost')
        self.port = port if port is not None else int(os.environ.get('MCP_HOUDINI_PORT', '9877'))
        self.running = False
        self.socket = None
        # Multi-client support (don/fixes 2026-04-26): map of
        # client_sock -> per-client recv buffer. Each tick we drain all
        # pending accepts, then recv from every client and dispatch their
        # complete JSON commands. Replaces the previous single-client
        # `self.client + self.buffer` design that starved concurrent
        # workshop-mcp sessions and made `isPortBound()` probes time out.
        self.clients = {}
        self.timer = None

    def start(self):
        """Begin listening on the given port; sets up a QTimer to poll for data."""
        self.running = True
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        try:
            self.socket.bind((self.host, self.port))
            # Backlog 64 — generous enough for 4-8 concurrent Claude
            # sessions plus their workshop-mcp probe traffic without the
            # kernel queue ever filling up. Default backlog of 1 silently
            # drops SYNs once one client is queued, which manifests as
            # workshop-mcp's `isPortBound()` timing out at 1 second.
            self.socket.listen(64)
            self.socket.setblocking(False)

            # Create a timer in the main thread to process server events
            self.timer = QtCore.QTimer()
            self.timer.timeout.connect(self._process_server)
            self.timer.start(100)  # 100ms interval

            print(f"HoudiniMCP server started on {self.host}:{self.port} (multi-client, backlog 64)")
        except Exception as e:
            print(f"Failed to start server: {str(e)}")
            self.stop()

    def stop(self):
        """Stop listening; close sockets and timers."""
        self.running = False
        if self.timer:
            self.timer.stop()
            self.timer = None
        if self.socket:
            try:
                self.socket.close()
            except Exception:
                pass
        for client_sock in list(self.clients.keys()):
            try:
                client_sock.close()
            except Exception:
                pass
        self.clients.clear()
        self.socket = None
        print("HoudiniMCP server stopped")

    def _process_server(self):
        """
        Timer callback to accept connections and process any incoming data.
        This runs in the main Houdini thread to avoid concurrency issues
        with the `hou` API. Multi-client design (2026-04-26):

        1. Drain pending accepts in a loop until BlockingIOError. Allows
           any number of concurrent workshop-mcp / Claude sessions to
           hold persistent connections.
        2. For each connected client, attempt a non-blocking recv and
           parse complete JSON commands; dispatch and write the response
           back to the originating client.
        3. On peer-close or error, drop the client from the map.

        Commands still execute serially on the Houdini main thread (one
        per tick), so the multi-client model gives parallel *connections*
        but not parallel *execution* — appropriate given the `hou` API's
        thread-affinity requirements.
        """
        if not self.running:
            return

        # 1. Accept all pending new clients
        while self.socket:
            try:
                client_sock, address = self.socket.accept()
                client_sock.setblocking(False)
                self.clients[client_sock] = b''
                print(f"Connected to client: {address} (total clients: {len(self.clients)})")
            except BlockingIOError:
                break
            except Exception as e:
                print(f"Error accepting connection: {str(e)}")
                break

        # 2. Drain recv buffers + dispatch complete commands per client.
        # Iterate over a list copy because dispatch may close clients.
        dead = []
        for client_sock in list(self.clients.keys()):
            try:
                data = client_sock.recv(8192)
                if data:
                    self.clients[client_sock] += data
                    # Try to parse each accumulated buffer as one JSON
                    # message. The protocol assumes one command per
                    # connection-tick (no streaming). Incomplete payloads
                    # remain buffered until the next tick.
                    try:
                        command = json.loads(self.clients[client_sock].decode('utf-8'))
                        self.clients[client_sock] = b''
                        response = self.execute_command(command)
                        response_json = json.dumps(response)
                        client_sock.sendall(response_json.encode('utf-8'))
                    except json.JSONDecodeError:
                        # Partial; wait for next tick.
                        pass
                else:
                    # Peer closed cleanly
                    dead.append(client_sock)
            except BlockingIOError:
                # Nothing to read right now; still healthy.
                pass
            except Exception as e:
                print(f"Error receiving from client: {str(e)}")
                dead.append(client_sock)

        # 3. Cleanup dropped clients
        for client_sock in dead:
            try:
                client_sock.close()
            except Exception:
                pass
            self.clients.pop(client_sock, None)
            print(f"Client disconnected (total clients: {len(self.clients)})")

    # -------------------------------------------------------------------------
    # Command Handling
    # -------------------------------------------------------------------------
    
    def execute_command(self, command):
        """Entry point for executing a JSON command from the client."""
        try:
            return self._execute_command_internal(command)
        except Exception as e:
            print(f"Error executing command: {str(e)}")
            traceback.print_exc()
            return {"status": "error", "message": str(e)}

    def _execute_command_internal(self, command):
        """
        Internal dispatcher that looks up 'cmd_type' from the JSON,
        calls the relevant function, and returns a JSON-friendly dict.
        """
        cmd_type = command.get("type")
        params = command.get("params", {})

        # Always-available handlers
        handlers = {
            "get_scene_info": self.get_scene_info,
            "create_node": self.create_node,
            "modify_node": self.modify_node,
            "delete_node": self.delete_node,
            "get_node_info": self.get_node_info,
            "execute_code": self.execute_code,
            "set_material": self.set_material,
            "get_asset_lib_status": self.get_asset_lib_status,
            "import_opus_url": self.handle_import_opus_url,
            # Render handlers
            "render_single_view": self.handle_render_single_view,
            "render_quad_view": self.handle_render_quad_view,
            "render_specific_camera": self.handle_render_specific_camera,
            # Typed node ops (don/fixes 2026-04-26)
            "node_set_parm": self.node_set_parm,
            "node_set_parms": self.node_set_parms,
            "node_get_parms": self.node_get_parms,
            "node_connect": self.node_connect,
            "node_list": self.node_list,
            "node_delete": self.node_delete,
            # Persistence
            "save_hip": self.save_hip,
            "load_hip": self.load_hip,
            # Geometry inspection
            "geometry_stats": self.geometry_stats,
            # HDA authoring + introspection
            "hda_create_from_subnet": self.hda_create_from_subnet,
            "hda_save": self.hda_save,
            "hda_install": self.hda_install,
            "hda_inspect": self.hda_inspect,
            "hda_set_parm_interface": self.hda_set_parm_interface,
            "hda_create_instance": self.hda_create_instance,
            # Channel-reference + Python SOP authoring
            "node_set_parm_expression": self.node_set_parm_expression,
            "python_sop_set_code": self.python_sop_set_code,
            # Typed SOP builders
            "sop_create_box": self.sop_create_box,
            "sop_create_attribwrangle": self.sop_create_attribwrangle,
            "sop_create_copytopoints": self.sop_create_copytopoints,
            "sop_create_merge": self.sop_create_merge,
            "sop_create_python": self.sop_create_python,
            # Viewport
            "viewport_frame_node": self.viewport_frame_node,
        }
        
        # If user has toggled asset library usage
        if getattr(hou.session, "houdinimcp_use_assetlib", False):
            asset_handlers = {
                "get_asset_categories": self.get_asset_categories,
                "search_assets": self.search_assets,
                "import_asset": self.import_asset,
            }
            handlers.update(asset_handlers)

        handler = handlers.get(cmd_type)
        if not handler:
            return {"status": "error", "message": f"Unknown command type: {cmd_type}"}
        
        print(f"Executing handler for {cmd_type}")
        result = handler(**params)
        print(f"Handler execution complete for {cmd_type}")
        return {"status": "success", "result": result}

    # -------------------------------------------------------------------------
    # Basic Info & Node Operations
    # -------------------------------------------------------------------------

    def get_asset_lib_status(self):
        """Checks if the user toggled asset library usage in hou.session."""
        use_assetlib = getattr(hou.session, "houdinimcp_use_assetlib", False)
        msg = ("Asset library usage is enabled." 
               if use_assetlib 
               else "Asset library usage is disabled.")
        return {"enabled": use_assetlib, "message": msg}

    def get_scene_info(self):
        """Returns basic info about the current .hip file and a few top-level nodes."""
        try:
            hip_file = hou.hipFile.name()
            scene_info = {
                "name": os.path.basename(hip_file) if hip_file else "Untitled",
                "filepath": hip_file or "",
                "node_count": len(hou.node("/").allSubChildren()),
                "nodes": [],
                "fps": hou.fps(),
                "start_frame": hou.playbar.frameRange()[0],
                "end_frame": hou.playbar.frameRange()[1],
            }
            
            # Collect limited node info from key contexts
            root = hou.node("/")
            contexts = ["obj", "shop", "out", "ch", "vex", "stage"]
            top_nodes = []
            
            for ctx_name in contexts:
                ctx_node = root.node(ctx_name)
                if ctx_node:
                    children = ctx_node.children()
                    for node in children:
                        if len(top_nodes) >= 10:
                            break
                        top_nodes.append({
                            "name": node.name(),
                            "path": node.path(),
                            "type": node.type().name(),
                            "category": ctx_name,
                        })
                    if len(top_nodes) >= 10:
                        break
            
            scene_info["nodes"] = top_nodes
            return scene_info
        
        except Exception as e:
            traceback.print_exc()
            return {"error": str(e)}

    def create_node(self, node_type, parent_path="/obj", name=None, position=None, parameters=None):
        """Creates a new node in the specified parent."""
        try:
            parent = hou.node(parent_path)
            if not parent:
                raise ValueError(f"Parent path not found: {parent_path}")
            
            node = parent.createNode(node_type, node_name=name)
            if position and len(position) >= 2:
                node.setPosition([position[0], position[1]])
            if parameters:
                for p_name, p_val in parameters.items():
                    parm = node.parm(p_name)
                    if parm:
                        parm.set(p_val)
            
            return {
                "name": node.name(),
                "path": node.path(),
                "type": node.type().name(),
                "position": list(node.position()),
            }
        except Exception as e:
            raise Exception(f"Failed to create node: {str(e)}")

    def modify_node(self, path, parameters=None, position=None, name=None):
        """Modifies an existing node."""
        node = hou.node(path)
        if not node:
            raise ValueError(f"Node not found: {path}")
        
        changes = []
        old_name = node.name()
        
        if name and name != old_name:
            node.setName(name)
            changes.append(f"Renamed from {old_name} to {name}")
        
        if position and len(position) >= 2:
            node.setPosition([position[0], position[1]])
            changes.append(f"Position set to {position}")
        
        if parameters:
            for p_name, p_val in parameters.items():
                parm = node.parm(p_name)
                if parm:
                    old_val = parm.eval()
                    parm.set(p_val)
                    changes.append(f"Parameter {p_name} changed from {old_val} to {p_val}")
        
        return {"path": node.path(), "changes": changes}

    def delete_node(self, path):
        """Deletes a node from the scene."""
        node = hou.node(path)
        if not node:
            raise ValueError(f"Node not found: {path}")
        node_path = node.path()
        node_name = node.name()
        node.destroy()
        return {"deleted": node_path, "name": node_name}

    def get_node_info(self, path):
        """Returns detailed information about a single node."""
        node = hou.node(path)
        if not node:
            raise ValueError(f"Node not found: {path}")
        
        node_info = {
            "name": node.name(),
            "path": node.path(),
            "type": node.type().name(),
            "category": node.type().category().name(),
            "position": [node.position()[0], node.position()[1]],
            "color": list(node.color()) if node.color() else None,
            "is_bypassed": node.isBypassed(),
            "is_displayed": getattr(node, "isDisplayFlagSet", lambda: None)(),
            "is_rendered": getattr(node, "isRenderFlagSet", lambda: None)(),
            "parameters": [],
            "inputs": [],
            "outputs": []
        }

        # Limit to 20 parameters for brevity
        for i, parm in enumerate(node.parms()):
            if i >= 20:
                break
            node_info["parameters"].append({
                "name": parm.name(),
                "label": parm.label(),
                "value": str(parm.eval()),
                "raw_value": parm.rawValue(),
                "type": parm.parmTemplate().type().name()
            })

        # Inputs
        for i, in_node in enumerate(node.inputs()):
            if in_node:
                node_info["inputs"].append({
                    "index": i,
                    "name": in_node.name(),
                    "path": in_node.path(),
                    "type": in_node.type().name()
                })

        # Outputs
        for i, out_conn in enumerate(node.outputConnections()):
            out_node = out_conn.outputNode()
            node_info["outputs"].append({
                "index": i,
                "name": out_node.name(),
                "path": out_node.path(),
                "type": out_node.type().name(),
                "input_index": out_conn.inputIndex()
            })

        return node_info

    # -------------------------------------------------------------------------
    # Typed node ops (added on don/fixes 2026-04-26)
    #
    # The classic API exposed `create_node`/`modify_node`/`delete_node`/
    # `get_node_info` plus the `execute_code` escape hatch. For HDA-authoring
    # workflows, the per-call cost of going through `execute_code` is high
    # (verbose, error-prone, no schema), so these handlers wrap the most
    # common operations as typed dispatches. See houdini-kb card 43 for the
    # design rationale and card 35 for the introspection patterns these
    # enable.
    # -------------------------------------------------------------------------

    def node_set_parm(self, path, name, value):
        """Set a single parameter on a node. Returns the old + new value."""
        node = hou.node(path)
        if not node:
            raise ValueError(f"Node not found: {path}")
        parm = node.parm(name) or node.parmTuple(name)
        if parm is None:
            raise ValueError(f"Parameter not found: {path}/{name}")
        old = parm.eval()
        parm.set(value)
        return {"path": node.path(), "parm": name, "old": old, "new": parm.eval()}

    def node_set_parms(self, path, parms):
        """Set many parameters in one call. parms is a dict of name -> value."""
        node = hou.node(path)
        if not node:
            raise ValueError(f"Node not found: {path}")
        results = {}
        missing = []
        for n, v in parms.items():
            p = node.parm(n) or node.parmTuple(n)
            if p is None:
                missing.append(n)
                continue
            old = p.eval()
            p.set(v)
            results[n] = {"old": old, "new": p.eval()}
        return {"path": node.path(), "set": results, "missing": missing}

    def node_get_parms(self, path, names=None):
        """Read a node's parameter values. If names is None, returns all parms.
        Returns a dict of name -> {value, label, type}."""
        node = hou.node(path)
        if not node:
            raise ValueError(f"Node not found: {path}")
        if names is None:
            parms = node.parms()
        else:
            parms = [node.parm(n) or node.parmTuple(n) for n in names]
        result = {}
        for parm in parms:
            if parm is None:
                continue
            try:
                val = parm.eval()
                # Make sure it's JSON-serializable
                import json as _json
                _json.dumps(val)
            except (TypeError, ValueError):
                val = str(parm.eval())
            tmpl = parm.parmTemplate() if hasattr(parm, "parmTemplate") else None
            result[parm.name()] = {
                "value": val,
                "raw": parm.rawValue() if hasattr(parm, "rawValue") else None,
                "label": tmpl.label() if tmpl else None,
                "type": tmpl.type().name() if tmpl else None,
            }
        return {"path": node.path(), "parms": result}

    def node_connect(self, from_path, to_path, from_output=0, to_input=0):
        """Wire two nodes together. from_path's <from_output> feeds to_path's <to_input>."""
        src = hou.node(from_path)
        dst = hou.node(to_path)
        if not src:
            raise ValueError(f"Source node not found: {from_path}")
        if not dst:
            raise ValueError(f"Destination node not found: {to_path}")
        dst.setInput(to_input, src, from_output)
        return {
            "from": src.path(),
            "to": dst.path(),
            "from_output": from_output,
            "to_input": to_input,
        }

    def node_list(self, parent_path="/obj", depth=1):
        """List children of a node. depth=1 is shallow; higher depths recurse."""
        parent = hou.node(parent_path)
        if not parent:
            raise ValueError(f"Parent node not found: {parent_path}")

        def _walk(n, current_depth):
            items = []
            for c in n.children():
                entry = {
                    "name": c.name(),
                    "path": c.path(),
                    "type": c.type().name(),
                    "category": c.type().category().name(),
                    "is_subnet": c.isSubNetwork() if hasattr(c, "isSubNetwork") else False,
                    "child_count": len(c.children()),
                }
                items.append(entry)
                if current_depth < depth and c.children():
                    items.extend(_walk(c, current_depth + 1))
            return items

        return {"parent": parent.path(), "children": _walk(parent, 1)}

    def node_delete(self, path):
        """Delete a node. Alias for delete_node with the consistent node_* prefix."""
        return self.delete_node(path)

    # -------------------------------------------------------------------------
    # Persistence
    # -------------------------------------------------------------------------

    def save_hip(self, path=None):
        """Save the current scene. If path is None, saves to the existing path."""
        if path:
            hou.hipFile.save(file_name=path)
        else:
            hou.hipFile.save()
        return {
            "path": hou.hipFile.path(),
            "name": hou.hipFile.basename(),
            "saved": True,
        }

    def load_hip(self, path, suppress_save_prompt=True):
        """Load a .hip / .hipnc file."""
        hou.hipFile.load(file_name=path, suppress_save_prompt=suppress_save_prompt)
        return {
            "path": hou.hipFile.path(),
            "name": hou.hipFile.basename(),
            "loaded": True,
        }

    # -------------------------------------------------------------------------
    # Geometry inspection
    # -------------------------------------------------------------------------

    def geometry_stats(self, node_path):
        """Cook a SOP and return point/prim/attribute counts plus errors.

        This forces a cook by accessing .geometry(); if the node isn't a SOP
        with cookable geometry, raises a clear error.
        """
        node = hou.node(node_path)
        if not node:
            raise ValueError(f"Node not found: {node_path}")
        if not hasattr(node, "geometry"):
            raise ValueError(f"Node {node_path} has no geometry (not a SOP?)")

        try:
            geo = node.geometry()
        except hou.OperationFailed as e:
            return {
                "path": node.path(),
                "cooked": False,
                "errors": [str(e)],
                "warnings": list(node.warnings()),
            }

        if geo is None:
            return {
                "path": node.path(),
                "cooked": False,
                "errors": list(node.errors()),
                "warnings": list(node.warnings()),
            }

        return {
            "path": node.path(),
            "cooked": True,
            "point_count": len(geo.points()),
            "prim_count": len(geo.prims()),
            "vertex_count": sum(len(p.vertices()) for p in geo.prims()),
            "attributes": {
                "detail": [a.name() for a in geo.globalAttribs()],
                "point": [a.name() for a in geo.pointAttribs()],
                "prim": [a.name() for a in geo.primAttribs()],
                "vertex": [a.name() for a in geo.vertexAttribs()],
            },
            "groups": {
                "point": [g.name() for g in geo.pointGroups()],
                "prim": [g.name() for g in geo.primGroups()],
                "edge": [g.name() for g in geo.edgeGroups()],
            },
            "errors": list(node.errors()),
            "warnings": list(node.warnings()),
        }

    # -------------------------------------------------------------------------
    # HDA authoring + introspection
    # -------------------------------------------------------------------------

    def hda_create_from_subnet(self, node_path, library_path, name, namespace=None,
                                version="1.0", label=None, min_inputs=0, max_inputs=4):
        """Promote a subnet to a Houdini Digital Asset.

        Internal name is built as `<namespace>::<name>::<version>` if namespace
        given, or `<name>::<version>` otherwise. label defaults to the
        title-cased name if not supplied. The subnet at node_path is converted
        in-place.
        """
        node = hou.node(node_path)
        if not node:
            raise ValueError(f"Node not found: {node_path}")

        if namespace:
            type_name = f"{namespace}::{name}::{version}"
        else:
            type_name = f"{name}::{version}"

        if label is None:
            label = name.replace("_", " ").title()

        # Expand $HIP etc.
        library_path = hou.expandString(library_path)

        new_node = node.createDigitalAsset(
            name=type_name,
            hda_file_name=library_path,
            description=label,
            min_num_inputs=min_inputs,
            max_num_inputs=max_inputs,
            ignore_external_references=True,
        )

        return {
            "asset_path": new_node.path(),
            "type_name": type_name,
            "library": library_path,
            "label": label,
            "min_inputs": min_inputs,
            "max_inputs": max_inputs,
        }

    def hda_save(self, node_path):
        """Save an HDA instance's current definition back to its library file."""
        node = hou.node(node_path)
        if not node:
            raise ValueError(f"Node not found: {node_path}")
        definition = node.type().definition()
        if definition is None:
            raise ValueError(f"Node {node_path} is not an HDA instance")
        path = definition.libraryFilePath()
        definition.save(path)
        return {
            "library": path,
            "type_name": definition.nodeTypeName(),
            "saved": True,
        }

    def hda_install(self, library_path):
        """Install an HDA library file into the current Houdini session."""
        library_path = hou.expandString(library_path)
        hou.hda.installFile(library_path)
        # Report which definitions got installed
        defs = hou.hda.definitionsInFile(library_path)
        return {
            "library": library_path,
            "installed": True,
            "definitions": [
                {
                    "name": d.nodeTypeName(),
                    "category": d.nodeTypeCategory().name(),
                }
                for d in defs
            ],
        }

    def hda_inspect(self, library_path, include_parms=True,
                    include_internal_network=False, include_section_contents=False):
        """Read an HDA library's definitions without installing.

        Returns name, category, version, input bounds, parm interface tree,
        and section names. Useful for round-trip validation: author an HDA,
        save it, then `hda_inspect` to assert the result matches the spec.

        Optional fields (off by default — opt-in to keep the response small):
          - include_internal_network: include the HDA's contained SOP tree
            (instantiates a temp instance, walks children(), tears down).
          - include_section_contents: include the text body of every section
            (PythonModule, OnCreated, Help, etc.) as a dict.
        """
        library_path = hou.expandString(library_path)
        defs = hou.hda.definitionsInFile(library_path)

        def _walk_parms(ptg_or_folder):
            items = []
            iterator = ptg_or_folder.parmTemplates() if hasattr(ptg_or_folder, "parmTemplates") else []
            for pt in iterator:
                entry = {
                    "name": pt.name(),
                    "label": pt.label(),
                    "type": type(pt).__name__,
                }
                if hasattr(pt, "numComponents"):
                    entry["components"] = pt.numComponents()
                if hasattr(pt, "defaultValue"):
                    try:
                        entry["default"] = pt.defaultValue()
                    except Exception:
                        pass
                if hasattr(pt, "tags"):
                    tags = pt.tags()
                    if tags:
                        entry["tags"] = dict(tags)
                if isinstance(pt, hou.FolderParmTemplate):
                    entry["folder_type"] = pt.folderType().name()
                    entry["children"] = _walk_parms(pt)
                items.append(entry)
            return items

        def _walk_internal_network(d):
            """Instantiate a temp instance, walk its children, tear it down."""
            # Make sure the def is installed first; else createNode fails
            if d.libraryFilePath() not in hou.hda.loadedFiles():
                hou.hda.installFile(d.libraryFilePath())
            # Find a parent compatible with this node's category
            cat_name = d.nodeTypeCategory().name()
            parent_path_map = {
                "Sop": "/obj",   # need a geo container
                "Object": "/obj",
                "Dop": "/obj",
                "Lop": "/stage",
                "Cop2": "/img",
            }
            parent_root = parent_path_map.get(cat_name, "/obj")
            parent = hou.node(parent_root)
            if parent is None:
                return None
            try:
                # SOP HDA needs a geo container as parent
                if cat_name == "Sop":
                    geo = parent.createNode("geo", "_introspect_tmp")
                    inst_parent = geo
                else:
                    inst_parent = parent
                inst = inst_parent.createNode(d.nodeTypeName(), "_introspect_inst")
                try:
                    inst.allowEditingOfContents()
                except Exception:
                    pass
                tree = []
                for child in inst.children():
                    tree.append({
                        "path": child.path().split("_introspect_inst", 1)[-1],
                        "name": child.name(),
                        "type": child.type().name(),
                    })
                # Cleanup
                if cat_name == "Sop":
                    geo.destroy()
                else:
                    inst.destroy()
                return tree
            except Exception as e:
                return {"error": str(e)}

        result = []
        for d in defs:
            entry = {
                "name": d.nodeTypeName(),
                "category": d.nodeTypeCategory().name(),
                "description": d.description(),
                "version": d.version(),
                "library": d.libraryFilePath(),
                "min_inputs": d.minNumInputs(),
                "max_inputs": d.maxNumInputs(),
                "section_names": list(d.sections().keys()),
            }
            if include_parms:
                ptg = d.parmTemplateGroup()
                entry["parms"] = _walk_parms(ptg)
            if include_section_contents:
                sections = {}
                for sec_name, sec in d.sections().items():
                    try:
                        sections[sec_name] = sec.contents()
                    except Exception as e:
                        sections[sec_name] = f"<error reading: {e}>"
                entry["sections"] = sections
            if include_internal_network:
                entry["internal_network"] = _walk_internal_network(d)
            result.append(entry)
        return {"library": library_path, "definitions": result}

    # -------------------------------------------------------------------------
    # HDA parameter-interface authoring (don/fixes 2026-04-26)
    # -------------------------------------------------------------------------

    def _build_parm_template(self, spec):
        """Build a hou.ParmTemplate from a JSON spec dict. Recursive for folders.

        Returns a configured ParmTemplate or None if the type is unknown.
        Spec format documented in `hda_set_parm_interface`.
        """
        ptype = (spec.get("type") or "").lower()
        name = spec.get("name")
        if not name:
            return None
        label = spec.get("label", name.replace("_", " ").title())
        help_text = spec.get("help", "")
        tags = dict(spec.get("tags") or {})

        template = None

        if ptype == "folder":
            folder_type_str = (spec.get("folder_type") or "tabs").lower()
            # Lazy lookup so a missing-attribute exception doesn't blow up
            # the whole map construction. Houdini 21 doesn't have Border
            # (the older API name); ImportBlock is new in 21.
            folder_type_aliases = {
                "tabs": "Tabs",
                "simple": "Simple",
                "collapsible": "Collapsible",
                "border": "Border",
                "radiobuttons": "RadioButtons",
                "multiparm_block": "MultiparmBlock",
                "scrolling_multiparm_block": "ScrollingMultiparmBlock",
                "tabbed_multiparm_block": "TabbedMultiparmBlock",
                "import_block": "ImportBlock",
            }
            ftype_attr = folder_type_aliases.get(folder_type_str, "Tabs")
            ftype = getattr(hou.folderType, ftype_attr,
                           getattr(hou.folderType, "Tabs"))
            template = hou.FolderParmTemplate(name, label, folder_type=ftype)
            for child_spec in spec.get("children", []):
                child = self._build_parm_template(child_spec)
                if child is not None:
                    template.addParmTemplate(child)

        elif ptype == "float":
            components = int(spec.get("components", 1))
            default = spec.get("default", 0.0)
            if not isinstance(default, (list, tuple)):
                default = [default] * components
            kwargs = dict(default_value=tuple(default))
            if "min" in spec:
                kwargs["min"] = float(spec["min"])
            if "max" in spec:
                kwargs["max"] = float(spec["max"])
            if "min_is_strict" in spec:
                kwargs["min_is_strict"] = bool(spec["min_is_strict"])
            if "max_is_strict" in spec:
                kwargs["max_is_strict"] = bool(spec["max_is_strict"])
            template = hou.FloatParmTemplate(name, label, components, **kwargs)

        elif ptype == "int":
            components = int(spec.get("components", 1))
            default = spec.get("default", 0)
            if not isinstance(default, (list, tuple)):
                default = [default] * components
            kwargs = dict(default_value=tuple(int(d) for d in default))
            if "min" in spec:
                kwargs["min"] = int(spec["min"])
            if "max" in spec:
                kwargs["max"] = int(spec["max"])
            template = hou.IntParmTemplate(name, label, components, **kwargs)

        elif ptype == "string":
            string_type_str = (spec.get("string_type") or "regular").lower()
            st_map = {
                "regular": hou.stringParmType.Regular,
                "file_reference": hou.stringParmType.FileReference,
                "node_reference": hou.stringParmType.NodeReference,
            }
            string_type = st_map.get(string_type_str, hou.stringParmType.Regular)
            components = int(spec.get("components", 1))
            default = spec.get("default", "")
            if not isinstance(default, (list, tuple)):
                default = [default] * components
            template = hou.StringParmTemplate(
                name, label, components,
                default_value=tuple(default),
                string_type=string_type,
            )

        elif ptype == "toggle":
            template = hou.ToggleParmTemplate(name, label, default_value=bool(spec.get("default", False)))

        elif ptype == "menu":
            items = tuple(spec.get("items", []))
            labels = tuple(spec.get("labels", items))
            template = hou.MenuParmTemplate(
                name, label,
                menu_items=items,
                menu_labels=labels,
                default_value=int(spec.get("default", 0)),
            )

        elif ptype == "button":
            template = hou.ButtonParmTemplate(name, label)
            callback = spec.get("callback")
            if callback:
                tags.setdefault("script_callback", callback)
                tags.setdefault("script_callback_language",
                                spec.get("callback_language", "python"))

        elif ptype == "color":
            default = spec.get("default", [1.0, 1.0, 1.0])
            if not isinstance(default, (list, tuple)) or len(default) != 3:
                default = [1.0, 1.0, 1.0]
            template = hou.FloatParmTemplate(
                name, label, 3,
                default_value=tuple(float(c) for c in default),
                min=0.0, max=1.0,
                look=hou.parmLook.ColorSquare,
                naming_scheme=hou.parmNamingScheme.RGBA,
            )

        elif ptype == "vector3":
            default = spec.get("default", [0.0, 0.0, 0.0])
            if not isinstance(default, (list, tuple)) or len(default) != 3:
                default = [0.0, 0.0, 0.0]
            kwargs = dict(default_value=tuple(float(c) for c in default))
            if "min" in spec:
                kwargs["min"] = float(spec["min"])
            if "max" in spec:
                kwargs["max"] = float(spec["max"])
            template = hou.FloatParmTemplate(
                name, label, 3,
                naming_scheme=hou.parmNamingScheme.XYZW,
                **kwargs,
            )

        elif ptype == "ramp":
            ramp_type_str = (spec.get("ramp_type") or "float").lower()
            ramp_type = (hou.rampParmType.Float if ramp_type_str == "float"
                         else hou.rampParmType.Color)
            basis_str = (spec.get("default_basis") or "linear").lower()
            basis_aliases = {
                "linear": "Linear",
                "constant": "Constant",
                "catmullrom": "CatmullRom",
                "monotonecubic": "MonotoneCubic",
                "bezier": "Bezier",
                "bspline": "BSpline",
                "hermite": "Hermite",
            }
            basis_attr = basis_aliases.get(basis_str, "Linear")
            basis = getattr(hou.rampBasis, basis_attr,
                           getattr(hou.rampBasis, "Linear"))
            template = hou.RampParmTemplate(
                name, label,
                ramp_parm_type=ramp_type,
                default_value=int(spec.get("default_points", 2)),
                default_basis=basis,
            )

        elif ptype == "separator":
            template = hou.SeparatorParmTemplate(name)

        elif ptype == "label":
            template = hou.LabelParmTemplate(name, label)

        else:
            return None  # unknown type

        # Attach common decorations
        if template is not None:
            if help_text:
                try:
                    template.setHelp(help_text)
                except Exception:
                    pass
            if tags:
                try:
                    template.setTags(tags)
                except Exception:
                    pass
            if "disable_when" in spec:
                try:
                    template.setDisableWhen(spec["disable_when"])
                except Exception:
                    pass
            if "hide_when" in spec:
                try:
                    template.setHideWhen(spec["hide_when"])
                except Exception:
                    pass

        return template

    def hda_set_parm_interface(self, node_path, parms, save=True):
        """Apply a parm-tree spec to the HDA *definition* (not the instance).

        This avoids the foot-gun where `Node.setParmTemplateGroup(ptg)` +
        `definition.save()` silently fails to persist the type's interface
        (the save reads the definition's group, which never received the edit).
        We always write to the definition.

        Spec format: a list of parm specs at the top level. Each parm spec
        is a dict with at minimum {"type", "name"}. Common types:

          - "folder": {type, name, label, folder_type, children}
            folder_type: tabs (default) | simple | collapsible | border |
                         radiobuttons | multiparm_block |
                         scrolling_multiparm_block | tabbed_multiparm_block
          - "float":   {type, name, label, components?, default, min, max,
                        min_is_strict, max_is_strict}
          - "int":     {type, name, label, components?, default, min, max}
          - "string":  {type, name, label, components?, default,
                        string_type: regular | file_reference | node_reference}
          - "toggle":  {type, name, label, default}
          - "menu":    {type, name, label, items[], labels[], default}
          - "button":  {type, name, label, callback?, callback_language?}
          - "color":   {type, name, label, default[3]} — shorthand for vec3 RGBA
          - "vector3": {type, name, label, default[3], min, max} — XYZ-named
          - "ramp":    {type, name, label, ramp_type: float|color,
                        default_points, default_basis}
          - "separator": {type, name}
          - "label":   {type, name, label}

        All parm specs accept optional: help, tags (dict),
        disable_when (string), hide_when (string).

        Existing top-level templates in the parm interface are cleared before
        applying the new spec.

        If save=True (default), persists the library to disk after applying.

        Returns: post-save introspection dict with library_path, type_name,
        parm_count, and the actual on-disk parm tree.
        """
        node = hou.node(node_path)
        if node is None:
            raise ValueError(f"Node not found: {node_path}")

        node_type = node.type()
        hda_def = node_type.definition()
        if hda_def is None:
            raise ValueError(
                f"Node {node_path} (type {node_type.name()}) is not an HDA "
                "instance — promote with hda_create_from_subnet first"
            )

        # Build a fresh ParmTemplateGroup off the current one (preserves the
        # group's metadata) and clear the templates inside it.
        ptg = hda_def.parmTemplateGroup()
        for pt in list(ptg.parmTemplates()):
            ptg.remove(pt.name())

        # Walk the spec
        for parm_spec in (parms or []):
            template = self._build_parm_template(parm_spec)
            if template is not None:
                ptg.append(template)

        # Apply to *definition*, NOT the instance
        hda_def.setParmTemplateGroup(ptg)
        if save:
            hda_def.save(hda_def.libraryFilePath())

        # Read back for verification
        ptg_after = hda_def.parmTemplateGroup()

        def _serialize(pt_iter):
            out = []
            for pt in pt_iter:
                item = {
                    "name": pt.name(),
                    "label": pt.label(),
                    "type": type(pt).__name__,
                }
                if hasattr(pt, "numComponents"):
                    item["components"] = pt.numComponents()
                if hasattr(pt, "defaultValue"):
                    try:
                        item["default"] = pt.defaultValue()
                    except Exception:
                        pass
                if isinstance(pt, hou.FolderParmTemplate):
                    item["folder_type"] = pt.folderType().name()
                    item["children"] = _serialize(pt.parmTemplates())
                out.append(item)
            return out

        return {
            "library": hda_def.libraryFilePath(),
            "type_name": hda_def.nodeTypeName(),
            "saved": save,
            "top_level_count": sum(1 for _ in ptg_after.parmTemplates()),
            "parms": _serialize(ptg_after.parmTemplates()),
        }

    def hda_create_instance(self, type_name, parent_path="/obj", name=None):
        """Drop a fresh instance of an installed HDA into a parent.

        For SOP-context HDAs, the parent must be a Geometry node; for OBJ
        HDAs, /obj works directly. We don't auto-create a geo container —
        caller is responsible for setting up the parent.

        Returns the new instance's path, type name, parm count, and any
        cook errors (after a forced cook).
        """
        parent = hou.node(parent_path)
        if parent is None:
            raise ValueError(f"Parent not found: {parent_path}")
        try:
            inst = parent.createNode(type_name, name)
        except hou.OperationFailed as e:
            raise ValueError(
                f"Failed to create instance of {type_name} in {parent_path}: {e}. "
                f"Is the HDA installed? Try hda_install first."
            )
        try:
            inst.cook(force=True)
            errs = inst.errors()
            warns = inst.warnings()
        except Exception as e:
            errs = (str(e),)
            warns = ()
        return {
            "path": inst.path(),
            "type_name": inst.type().name(),
            "parm_count": len(inst.parms()),
            "errors": list(errs),
            "warnings": list(warns),
        }

    # -------------------------------------------------------------------------
    # Python SOP code authoring + channel-reference expression
    # -------------------------------------------------------------------------

    def python_sop_set_code(self, path, code, cook=True):
        """Set the `python` parm on a Python SOP. Optionally force-cook and
        report errors/geometry stats.

        Args:
            path: Python SOP node path (creates one with create_node first
                  if needed).
            code: multi-line Python source. Pass as a raw string — bridge
                  does no escape transformation. Standard Python SOP idiom:

                    node = hou.pwd()
                    geo = node.geometry()
                    geo.clear()
                    # ... build geometry ...

            cook: if True (default), force-cook after set and return errors +
                  point/prim counts.
        """
        node = hou.node(path)
        if node is None:
            raise ValueError(f"Node not found: {path}")
        if "python" not in [p.name() for p in node.parms()]:
            raise ValueError(
                f"Node {path} (type {node.type().name()}) has no `python` parm. "
                "Is this a Python SOP?"
            )
        node.parm("python").set(code)
        result = {
            "path": node.path(),
            "code_length": len(code),
            "cooked": False,
        }
        if cook:
            try:
                node.cook(force=True)
                result["cooked"] = True
                result["errors"] = list(node.errors())
                result["warnings"] = list(node.warnings())
                geo = node.geometry()
                if geo is not None:
                    result["points"] = len(geo.points())
                    result["prims"] = len(geo.prims())
            except Exception as e:
                result["cook_exception"] = str(e)
                result["errors"] = list(node.errors())
        return result

    def node_set_parm_expression(self, path, name, expression, language="hscript"):
        """Set a parameter to a reference expression rather than a literal value.

        Use for channel references (`ch("../bezel")`), time references
        (`$F`), or any other dynamic-value pattern.

        Args:
            path: full node path
            name: parameter name
            expression: expression string (e.g. 'ch("../../bezel")')
            language: "hscript" (default) or "python"
        """
        node = hou.node(path)
        if node is None:
            raise ValueError(f"Node not found: {path}")
        parm = node.parm(name)
        if parm is None:
            raise ValueError(f"Parameter not found: {path}/{name}")
        lang_map = {
            "hscript": hou.exprLanguage.Hscript,
            "python": hou.exprLanguage.Python,
        }
        lang = lang_map.get(language.lower(), hou.exprLanguage.Hscript)
        parm.setExpression(expression, language=lang)
        return {
            "path": node.path(),
            "parm": name,
            "expression": parm.expression(),
            "language": language,
            "evaluated": parm.eval(),
        }

    # -------------------------------------------------------------------------
    # Typed SOP builders (don/fixes 2026-04-26)
    # Wrapping the create+configure pattern for the most common SOPs.
    # -------------------------------------------------------------------------

    def sop_create_box(self, parent_path, name="box1", size=(1.0, 1.0, 1.0),
                       t=(0.0, 0.0, 0.0)):
        """Create a Box SOP with size + translate. Returns the new node's path."""
        parent = hou.node(parent_path)
        if parent is None:
            raise ValueError(f"Parent not found: {parent_path}")
        n = parent.createNode("box", name)
        n.parmTuple("size").set(tuple(float(x) for x in size))
        n.parmTuple("t").set(tuple(float(x) for x in t))
        return {"path": n.path(), "type": "box", "size": list(size), "t": list(t)}

    def sop_create_attribwrangle(self, parent_path, name="wrangle1",
                                  snippet="", run_over="point", inputs=None):
        """Create an Attribute Wrangle with snippet + run-over class.

        run_over: "detail" / "primitive" / "point" / "vertex"
        inputs: optional list of node paths to connect to inputs in order
        """
        parent = hou.node(parent_path)
        if parent is None:
            raise ValueError(f"Parent not found: {parent_path}")
        n = parent.createNode("attribwrangle", name)
        n.parm("snippet").set(snippet or "")
        run_over_map = {"detail": 0, "primitive": 1, "point": 2, "vertex": 3}
        n.parm("class").set(run_over_map.get(run_over.lower(), 2))
        if inputs:
            for i, in_path in enumerate(inputs):
                src = hou.node(in_path)
                if src is None:
                    continue
                n.setInput(i, src)
        return {"path": n.path(), "type": "attribwrangle", "run_over": run_over}

    def sop_create_copytopoints(self, parent_path, name="copy1",
                                 template_input=None, target_input=None):
        """Create a Copy to Points SOP and wire two inputs.

        template_input: node path for the geometry to copy (input 0)
        target_input:   node path for the points to copy onto (input 1)
        """
        parent = hou.node(parent_path)
        if parent is None:
            raise ValueError(f"Parent not found: {parent_path}")
        n = parent.createNode("copytopoints::2.0", name)
        if template_input:
            src = hou.node(template_input)
            if src is not None:
                n.setInput(0, src)
        if target_input:
            tgt = hou.node(target_input)
            if tgt is not None:
                n.setInput(1, tgt)
        return {"path": n.path(), "type": "copytopoints::2.0"}

    def sop_create_merge(self, parent_path, name="merge1", inputs=None):
        """Create a Merge SOP with N inputs wired in order.

        inputs: list of node paths
        """
        parent = hou.node(parent_path)
        if parent is None:
            raise ValueError(f"Parent not found: {parent_path}")
        n = parent.createNode("merge", name)
        if inputs:
            for i, in_path in enumerate(inputs):
                src = hou.node(in_path)
                if src is not None:
                    n.setInput(i, src)
        return {"path": n.path(), "type": "merge", "input_count": len(inputs or [])}

    def sop_create_python(self, parent_path, name="python1", code=None,
                          inputs=None, cook=True):
        """Create a Python SOP with code + optional inputs.

        Combines create_node + python_sop_set_code in one call.
        """
        parent = hou.node(parent_path)
        if parent is None:
            raise ValueError(f"Parent not found: {parent_path}")
        n = parent.createNode("python", name)
        if inputs:
            for i, in_path in enumerate(inputs):
                src = hou.node(in_path)
                if src is not None:
                    n.setInput(i, src)
        if code is not None:
            n.parm("python").set(code)
        result = {"path": n.path(), "type": "python"}
        if cook and code is not None:
            try:
                n.cook(force=True)
                result["cooked"] = True
                result["errors"] = list(n.errors())
                result["warnings"] = list(n.warnings())
                geo = n.geometry()
                if geo is not None:
                    result["points"] = len(geo.points())
                    result["prims"] = len(geo.prims())
            except Exception as e:
                result["cook_exception"] = str(e)
                result["errors"] = list(n.errors())
        return result

    # -------------------------------------------------------------------------
    # Viewport (for visual feedback)
    # -------------------------------------------------------------------------

    def viewport_frame_node(self, node_path):
        """Frame the viewport on a node's geometry. Useful before screenshot."""
        node = hou.node(node_path)
        if not node:
            raise ValueError(f"Node not found: {node_path}")
        try:
            scene_viewer = hou.ui.paneTabOfType(hou.paneTabType.SceneViewer)
            if scene_viewer is None:
                raise RuntimeError("No SceneViewer pane found")
            viewport = scene_viewer.curViewport()
            viewport.frameSelected() if False else viewport.frameAll()
            return {"path": node.path(), "framed": True}
        except Exception as e:
            return {"path": node.path(), "framed": False, "error": str(e)}

    def execute_code(self, code):
        """Executes arbitrary Python code within Houdini."""
        stdout_capture = io.StringIO()
        stderr_capture = io.StringIO()
        try:
            namespace = {"hou": hou}
            # Capture stdout/stderr during exec
            with redirect_stdout(stdout_capture), redirect_stderr(stderr_capture):
                exec(code, namespace)

            # Success case: return execution status and captured output
            return {
                "executed": True,
                "stdout": stdout_capture.getvalue(),
                "stderr": stderr_capture.getvalue()
            }
        except Exception as e:
            # Failure case: print traceback to actual stderr for debugging in Houdini
            print("--- Houdini MCP: execute_code Error ---", file=sys.stderr)
            traceback.print_exc(file=sys.stderr)
            print("--- End Error ---", file=sys.stderr)
            # Re-raise the exception so it's caught by execute_command
            # and reported back as a standard error message.
            raise Exception(f"Code execution error: {str(e)}")

    # -------------------------------------------------------------------------
    # set_material (now completed)
    # -------------------------------------------------------------------------
    def set_material(self, node_path, material_type="principledshader", name=None, parameters=None):
        """
        Creates or applies a material to an OBJ node. 
        For example, we can create a Principled Shader in /mat 
        and assign it to a geometry node or set the 'shop_materialpath'.
        """
        try:
            target_node = hou.node(node_path)
            if not target_node:
                raise ValueError(f"Node not found: {node_path}")
            
            # Verify it's an OBJ node (i.e., category Object)
            if target_node.type().category().name() != "Object":
                raise ValueError(
                    f"Node {node_path} is not an OBJ-level node and cannot accept direct materials."
                )

            # Attempt to create/find a material in /mat (or /shop)
            mat_context = hou.node("/mat")
            if not mat_context:
                # Fallback: try /shop if /mat doesn't exist
                mat_context = hou.node("/shop")
                if not mat_context:
                    raise RuntimeError("No /mat or /shop context found to create materials.")

            mat_name = name or (f"{material_type}_auto")
            mat_node = mat_context.node(mat_name)
            if not mat_node:
                # Create a new material node
                mat_node = mat_context.createNode(material_type, mat_name)

            # Apply any parameter overrides
            if parameters:
                for k, v in parameters.items():
                    p = mat_node.parm(k)
                    if p:
                        p.set(v)

            # Now assign this material to the OBJ node
            # Typically, you either set a "shop_materialpath" parameter 
            # or inside the geometry, you create a Material SOP.
            mat_parm = target_node.parm("shop_materialpath")
            if mat_parm:
                mat_parm.set(mat_node.path())
            else:
                # If there's a geometry node inside, we might make or update a Material SOP
                geo_sop = target_node.node("geometry")
                if not geo_sop:
                    raise RuntimeError("No 'geometry' node found inside OBJ to apply material to.")
                
                material_sop = geo_sop.node("material1")
                if not material_sop:
                    material_sop = geo_sop.createNode("material", "material1")
                    # Hook it up to the chain
                    # For a brand-new geometry node, there's often a 'file1' SOP or similar
                    first_sop = None
                    for c in geo_sop.children():
                        if c.isDisplayFlagSet():
                            first_sop = c
                            break
                    if first_sop:
                        material_sop.setFirstInput(first_sop)
                    material_sop.setDisplayFlag(True)
                    material_sop.setRenderFlag(True)

                # The Material SOP typically has shop_materialpath1, shop_materialpath2, etc.
                mat_sop_parm = material_sop.parm("shop_materialpath1")
                if mat_sop_parm:
                    mat_sop_parm.set(mat_node.path())
                else:
                    raise RuntimeError(
                        "No shop_materialpath1 on Material SOP to assign the material."
                    )

            return {
                "status": "ok",
                "material_node": mat_node.path(),
                "applied_to": target_node.path(),
            }

        except Exception as e:
            traceback.print_exc()
            return {"status": "error", "message": str(e), "node": node_path}

    # -------------------------------------------------------------------------
    # NEW OPUS Import Handler and Helpers
    # -------------------------------------------------------------------------
    
    def _download_file(self, url, dest_folder):
        """
        Download from 'url' to local 'dest_folder', returning local filepath.
        Helper for import_opus_url.
        """
        if not url:
            raise ValueError("Download URL cannot be empty.")
        if not os.path.exists(dest_folder):
            os.makedirs(dest_folder, exist_ok=True)
    
        # Generate filename, ensure it ends with .zip if possible
        try:
            path_part = urlparse(url).path
            filename = os.path.basename(path_part) if path_part else f"{uuid.uuid4()}.zip"
            if not filename.lower().endswith('.zip'):
                filename += ".zip"
        except Exception:
             filename = f"{uuid.uuid4()}.zip" # Fallback
             
        local_path = os.path.join(dest_folder, filename)
        # Ensure forward slashes
        local_path = local_path.replace('\\', '/')
        print(f"  Downloading {url} => {local_path}")
    
        try:
            # Use requests (already imported) for downloading
            resp = requests.get(url, stream=True, timeout=60) # Add timeout
            resp.raise_for_status()
            with open(local_path, "wb") as f:
                for chunk in resp.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
            print(f"  Download complete: {local_path}")
            return local_path
        except requests.exceptions.RequestException as e:
             print(f"  Download failed: {str(e)}")
             # Clean up potentially incomplete file
             if os.path.exists(local_path):
                  try: os.remove(local_path)
                  except: pass
             raise ConnectionError(f"Failed to download file: {str(e)}") from e

    def _unzip_file(self, zip_path, dest_folder):
        """
        Unzip 'zip_path' into 'dest_folder'. Return list of extracted file paths.
        Helper for import_opus_url.
        """
        extracted_files = []
        print(f"  Unzipping {zip_path} => {dest_folder}")
        try:
            with zipfile.ZipFile(zip_path, 'r') as z:
                z.extractall(dest_folder)
                # Ensure forward slashes in extracted paths
                extracted_files = [os.path.join(dest_folder, p).replace('\\', '/') for p in z.namelist()]
            print(f"  Unzip complete. Extracted {len(extracted_files)} files.")
            return extracted_files
        except zipfile.BadZipFile as e:
             print(f"  Unzip failed: Bad zip file - {str(e)}")
             raise ValueError(f"Downloaded file is not a valid zip file: {str(e)}") from e
        except Exception as e:
             print(f"  Unzip failed: {str(e)}")
             raise IOError(f"Failed to unzip file: {str(e)}") from e

    def handle_import_opus_url(self, url, node_name="opus_import"):
        """
        Downloads a ZIP file from URL, unzips it, finds a USD file,
        and imports it into a new subnet in Houdini.
        """
        temp_dir = None
        try:
            # Create a unique temporary directory for download and extraction
            temp_dir = tempfile.mkdtemp(prefix="houdini_opus_import_")
            print(f"Created temporary directory: {temp_dir}")

            # Download the zip file
            zip_filepath = self._download_file(url, temp_dir)
            if not zip_filepath or not os.path.exists(zip_filepath):
                 raise FileNotFoundError("Download failed or file not found.")

            # Unzip the file
            extract_dir = os.path.join(temp_dir, "extracted")
            extracted_files = self._unzip_file(zip_filepath, extract_dir)
            if not extracted_files:
                 raise FileNotFoundError("Unzip failed or zip file was empty.")

            # Find the primary USD file (e.g., .usd, .usda, .usdc)
            # Also check for GLTF/GLB as the zip name was gltf.zip
            import_file = None
            possible_usd_extensions = (".usd", ".usda", ".usdc")
            possible_gltf_extensions = (".gltf", ".glb")
            
            # Prioritize USD files
            for f in extracted_files:
                if f.lower().endswith(possible_usd_extensions):
                    import_file = f
                    print(f"Found USD file: {import_file}")
                    break
            
            # If no USD found, check for GLTF/GLB
            if not import_file:
                for f in extracted_files:
                     if f.lower().endswith(possible_gltf_extensions):
                        import_file = f
                        print(f"Found GLTF/GLB file: {import_file}")
                        break # Take the first match
            
            if not import_file:
                 raise FileNotFoundError(f"No USD ({possible_usd_extensions}) or GLTF/GLB ({possible_gltf_extensions}) file found in the extracted contents.")

            # --- Import into Houdini using gltf_hierarchy node directly in /obj ---
            obj_context = hou.node("/obj")
            if not obj_context:
                 raise RuntimeError("Cannot find /obj context in Houdini.")
            
            # Create a gltf_hierarchy node directly in /obj
            node_actual_name = node_name or "opus_import"
            gltf_node = obj_context.createNode("gltf_hierarchy", node_actual_name)
            if not gltf_node:
                 raise RuntimeError(f"Failed to create gltf_hierarchy node '{node_actual_name}' in /obj.")
            print(f"Created gltf_hierarchy node: {gltf_node.path()}")

            # Set the filename parameter
            print(f"Setting filename on {gltf_node.path()} to {import_file}")
            try:
                 # Parameter name might vary slightly, check common names
                 param_name = "filename"
                 if not gltf_node.parm(param_name):
                      param_name = "file"
                      if not gltf_node.parm(param_name):
                           raise RuntimeError(f"Could not find filename parameter ('filename' or 'file') on {gltf_node.path()}")
                           
                 gltf_node.parm(param_name).set(import_file)
                 print(f"Set parameter '{param_name}' successfully.")
            except hou.Error as parm_e:
                 print(f"Error setting filename parameter on gltf_hierarchy node: {parm_e}")
                 raise RuntimeError(f"Failed to set filename on gltf_hierarchy node: {parm_e}") from parm_e

            # Press the Build Scene button
            build_scene_parm = gltf_node.parm("buildscene")
            if build_scene_parm:
                 print(f"Pressing 'Build Scene' button on {gltf_node.path()}")
                 build_scene_parm.pressButton()
            else:
                 print(f"Warning: Could not find 'buildscene' parameter on {gltf_node.path()}. Scene might not be built automatically.")

            # Layout nodes in /obj (optional, might be useful)
            obj_context.layoutChildren()
            
            # Return the path to the gltf_hierarchy node
            return {"status": "success", "imported_node_path": gltf_node.path(), "imported_file": import_file}

        except Exception as e:
            error_message = f"OPUS Import Failed: {str(e)}"
            print(error_message)
            traceback.print_exc() # Print full traceback to Houdini console
            # Re-raise to be caught by execute_command and sent back as standard error
            raise Exception(error_message) from e

        finally:
            # --- Cleanup --- 
            # Only delete the downloaded zip file, keep the extracted contents
            # as the gltf_hierarchy SOP needs to reference them.
            if zip_filepath and os.path.exists(zip_filepath):
                try:
                    os.remove(zip_filepath)
                    print(f"Cleaned up temporary zip file: {zip_filepath}")
                except Exception as cleanup_zip_e:
                    print(f"Warning: Failed to clean up temporary zip file {zip_filepath}: {cleanup_zip_e}")
            
            # Keep the temp_dir itself and the extracted folder for now
            # If keeping the temp dir is problematic, we could copy the needed files elsewhere
            # before deleting the temp_dir.
            # if temp_dir and os.path.exists(temp_dir):
            #     try:
            #         shutil.rmtree(temp_dir)
            #         print(f"Cleaned up temporary directory: {temp_dir}")
            #     except Exception as cleanup_e:
            #         print(f"Warning: Failed to clean up temporary directory {temp_dir}: {cleanup_e}")

    # -------------------------------------------------------------------------
    # NEW Render Command Handlers (using HoudiniMCPRender.py)
    # -------------------------------------------------------------------------
    # def _check_render_lib(self):
    #     """Helper to check if the render library was imported."""
    #     if HMCPLib is None:
    #         raise RuntimeError("HoudiniMCPRender library not available. Cannot execute render commands.")

    def _process_rendered_image(self, filepath, camera_path=None, view_name=None):
        """
        Helper to read, encode, get metadata, and clean up a rendered image file.
        Returns a dictionary compatible with the expected tool output.
        """
        if not filepath or not os.path.exists(filepath):
            return {"status": "error", "message": f"Rendered file not found: {filepath}", "origin": "_process_rendered_image"}
        

        # Determine format from extension
        _, ext = os.path.splitext(filepath)
        format = ext[1:].lower() if ext else 'unknown'

        # Get resolution from the camera if possible
        resolution = [0, 0]
        if camera_path:
                cam_node = hou.node(camera_path)
                if cam_node and cam_node.parm("resx") and cam_node.parm("resy"):
                    resolution = [cam_node.parm("resx").eval(), cam_node.parm("resy").eval()]
                else: # Fallback for camera not found or no res parms
                    print(f"Warning: Could not get resolution from camera {camera_path}")
                    # Could try to get from image header, but complex. Returning 0,0
                    pass
        
        # Read file and encode
        with open(filepath, "rb") as image_file:
            encoded_string = base64.b64encode(image_file.read()).decode('utf-8')
        
        result_data = {
            "status": "success",
            "format": format,
            "resolution": resolution, 
            "image_base64": encoded_string,
            "filepath_on_server": filepath # For debugging, maybe remove later
        }
        if view_name:
                result_data["view_name"] = view_name
                
        return result_data

        # except Exception as e:
        #     error_message = f"Failed to process rendered image {filepath}: {str(e)}"
        #     print(error_message)
        #     traceback.print_exc()
        #     return {"status": "error", "message": error_message, "origin": "_process_rendered_image"}
        # finally:
        #     # Clean up the temporary file
        #     if os.path.exists(filepath):
        #         try:
        #             os.remove(filepath)
        #             print(f"Cleaned up temporary render file: {filepath}")
        #         except Exception as cleanup_e:
        #             print(f"Warning: Failed to clean up temporary render file {filepath}: {cleanup_e}")

    def handle_render_single_view(self, orthographic=False, rotation=(0, 90, 0), render_path=None, render_engine="opengl", karma_engine="cpu"):
        """Handles the 'render_single_view' command."""
        # self._check_render_lib()
        
        # Use a temporary directory for the render output
        if not render_path:
            render_path = tempfile.gettempdir()
            
        try:
            # Ensure rotation is a tuple
            if isinstance(rotation, list): rotation = tuple(rotation)
            
            print(f"Calling HoudiniMCPRender.render_single_view with rotation={rotation}, ortho={orthographic}, engine={render_engine}...")
            filepath = render_single_view(
                orthographic=orthographic,
                rotation=rotation,
                render_path=render_path,
                render_engine=render_engine,
                karma_engine=karma_engine
            )
            print(f"render_single_view returned filepath: {filepath}")

            # Process the result
            # Determine camera path used (it's always /obj/MCP_CAMERA for this func)
            camera_path = "/obj/MCP_CAMERA"
            return self._process_rendered_image(filepath, camera_path)

        except Exception as e:
            error_message = f"Render Single View Failed: {str(e)}"
            print(error_message)
            traceback.print_exc()
            return {"status": "error", "message": error_message, "origin": "handle_render_single_view"}

    def handle_render_quad_view(self, orthographic=True, render_path=None, render_engine="opengl", karma_engine="cpu"):
        """Handles the 'render_quad_view' command."""
        # self._check_render_lib()
        
        if not render_path:
            render_path = tempfile.gettempdir()

        try:
            print(f"Calling HoudiniMCPRender.render_quad_view with ortho={orthographic}, engine={render_engine}...")
            filepaths = render_quad_view(
                orthographic=orthographic,
                render_path=render_path,
                render_engine=render_engine,
                karma_engine=karma_engine
            )
            print(f"render_quad_view returned filepaths: {filepaths}")

            # Process each resulting file
            results = []
            camera_path = "/obj/MCP_CAMERA" # Same camera is reused and modified
            for fp in filepaths:
                # Extract view name from filename if possible (e.g., MCP_OGL_RENDER_front_ortho.jpg -> front)
                view_name = None
                try:
                     filename = os.path.basename(fp)
                     parts = filename.split('_')
                     if len(parts) > 2: # Look for the part after engine/render type
                         view_name = parts[2] 
                except:
                     pass # Ignore errors extracting view name
                     
                results.append(self._process_rendered_image(fp, camera_path, view_name))
                
            # Return the list of results
            return {"status": "success", "results": results}

        except Exception as e:
            error_message = f"Render Quad View Failed: {str(e)}"
            print(error_message)
            traceback.print_exc()
            return {"status": "error", "message": error_message, "origin": "handle_render_quad_view"}

    def handle_render_specific_camera(self, camera_path, render_path=None, render_engine="opengl", karma_engine="cpu"):
        """Handles the 'render_specific_camera' command."""
        # self._check_render_lib()
        
        if not render_path:
            render_path = tempfile.gettempdir()
            
        if not camera_path or not hou.node(camera_path):
             return {"status": "error", "message": f"Camera path '{camera_path}' is invalid or node not found.", "origin": "handle_render_specific_camera"}

        try:
            print(f"Calling HoudiniMCPRender.render_specific_camera for camera={camera_path}, engine={render_engine}...")
            filepath = render_specific_camera(
                camera_path=camera_path,
                render_path=render_path,
                render_engine=render_engine,
                karma_engine=karma_engine
            )
            print(f"render_specific_camera returned filepath: {filepath}")

            # Process the result, using the provided camera_path
            return self._process_rendered_image(filepath, camera_path)

        except Exception as e:
            error_message = f"Render Specific Camera Failed: {str(e)}"
            print(error_message)
            traceback.print_exc()
            return {"status": "error", "message": error_message, "origin": "handle_render_specific_camera"}

    # -------------------------------------------------------------------------
    # Existing Placeholder asset library methods
    # -------------------------------------------------------------------------
    def get_asset_categories(self):
        """Placeholder for an asset library feature (e.g., Poly Haven)."""
        return {"error": "get_asset_categories not implemented"}

    def search_assets(self):
        """Placeholder for asset search logic."""
        return {"error": "search_assets not implemented"}

    def import_asset(self):
        """Placeholder for asset import logic."""
        return {"error": "import_asset not implemented"}
