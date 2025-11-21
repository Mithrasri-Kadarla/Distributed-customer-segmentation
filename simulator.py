"""
Distributed File System Simulator with File Recovery
Enhanced with CLI, full file operations, metadata tracking, crash/recovery, consistency, and block data recovery.
"""

import os
import random
import json     		   #to save and load data
import threading  	 #Ensures thread safety with locks to prevent concurrent access issues ( runs each task once at a blk)
import shlex  					#simple lexical analysis(sh.split()) process CLI inputs
import hashlib                   #Generates checksums to verify block data integrity.
from datetime import datetime

class MetadataManager:
    def __init__(self):
        self.metadata = {}  # filename -> {block_ids, version, replicas, timestamp, checksums}
        self.trash = {}    # filename -> metadata (for soft-deleted files)
        self.log_file = "dfs_log.json"
        self.trash_log_file = "dfs_trash_log.json"
        self.lock = threading.Lock()
        self.load_metadata()
        self.load_trash()

    def add_file(self, filename, block_ids, replicas, checksums):
        with self.lock:
            self.metadata[filename] = {
                "block_ids": block_ids,
                "version": 1,
                "replicas": replicas,
                "timestamp": datetime.now().isoformat(),
                "checksums": checksums
            }
            self._save_log()

    def update_file(self, filename, block_ids, replicas, checksums, expected_version):
        with self.lock:
            if filename in self.metadata and self.metadata[filename]["version"] != expected_version:
                raise Exception("Concurrent write detected, version mismatch.")
            self.metadata[filename]["block_ids"] = block_ids
            self.metadata[filename]["version"] = expected_version + 1
            self.metadata[filename]["replicas"] = replicas
            self.metadata[filename]["timestamp"] = datetime.now().isoformat()
            self.metadata[filename]["checksums"] = checksums
            self._save_log()

    def delete_file(self, filename):
        with self.lock:
            if filename in self.metadata:
                self.trash[filename] = self.metadata[filename]
                self.trash[filename]["deleted_at"] = datetime.now().isoformat()
                del self.metadata[filename]
                self._save_log()
                self._save_trash_log()
                return True
            return False

    def recover_file(self, filename):
        with self.lock:
            if filename in self.trash:
                self.metadata[filename] = self.trash[filename]
                del self.metadata[filename]["deleted_at"]
                del self.trash[filename]
                self._save_log()
                self._save_trash_log()
                print(f"File '{filename}' recovered successfully.")
                return True
            print(f"File '{filename}' not found in trash.")
            return False

    def get_metadata(self, filename):
        with self.lock:
            return self.metadata.get(filename, None)

    def _save_log(self):
        with open(self.log_file, 'w') as f:
            json.dump(self.metadata, f, indent=4)

    def _save_trash_log(self):
        with open(self.trash_log_file, 'w') as f:
            json.dump(self.trash, f, indent=4)

    def load_metadata(self):
        self.metadata = {}
        if os.path.exists(self.log_file):
            try:
                with open(self.log_file, 'r') as f:
                    self.metadata = json.load(f)
            except json.JSONDecodeError:
                print("Warning: Corrupted metadata log, initializing empty metadata.")

    def load_trash(self):
        self.trash = {}
        if os.path.exists(self.trash_log_file):
            try:
                with open(self.trash_log_file, 'r') as f:
                    self.trash = json.load(f)
            except json.JSONDecodeError:
                print("Warning: Corrupted trash log, initializing empty trash.")

class ReplicaManager:
    def __init__(self, node_count=5, replica_count=3):
        self.nodes = {}
        self.replica_count = replica_count
        self.node_count = node_count
        self.lock = threading.Lock()
        self._init_nodes()
        self.load_nodes()

    def _init_nodes(self):
        for i in range(1, self.node_count + 1):
            self.nodes[f'Node-{i}'] = {"blocks": [], "active": True}

    def distribute_block(self, block_id):
        with self.lock:
            active_nodes = [node for node, info in self.nodes.items() if info["active"]]
            if len(active_nodes) < self.replica_count:
                raise Exception("Not enough active nodes for replication")
            replicas = random.sample(active_nodes, self.replica_count)
            for node in replicas:
                self.nodes[node]["blocks"].append(block_id)
            self._save_log()
            return replicas

    def simulate_crash(self, node_id):
        with self.lock:
            if node_id not in self.nodes:
                raise ValueError(f"Node {node_id} does not exist.")
            self.nodes[node_id]["active"] = False
            print(f"Node {node_id} crashed.")
            self._save_log()

    def simulate_recovery(self, node_id):
        with self.lock:
            if node_id not in self.nodes:
                raise ValueError(f"Node {node_id} does not exist.")
            self.nodes[node_id]["active"] = True
            print(f"Node {node_id} recovered.")
            for block_id in self.nodes[node_id]["blocks"]:
                active_nodes = self.get_active_nodes_for_block(block_id)
                if len(active_nodes) < self.replica_count:
                    try:
                        new_replicas = self.distribute_block(block_id)
                        print(f"Redistributed block {block_id} to {new_replicas}")
                    except Exception as e:
                        print(f"Warning: Failed to redistribute block {block_id}: {e}")
            self._save_log()

    def _save_log(self):
        with open("nodes_log.json", 'w') as f:
            json.dump({k: {"blocks": v["blocks"], "active": v["active"]} for k, v in self.nodes.items()}, f, indent=4)

    def load_nodes(self):
        if os.path.exists("nodes_log.json"):
            try:
                with open("nodes_log.json", 'r') as f:
                    self.nodes.update({k: {"blocks": v["blocks"], "active": v["active"]} for k, v in json.load(f).items()})
            except json.JSONDecodeError:
                print("Warning: Corrupted nodes log, using default nodes.")
                self._init_nodes()

    def get_active_nodes_for_block(self, block_id):
        with self.lock:
            return [node for node, info in self.nodes.items() if block_id in info["blocks"] and info["active"]]

class FileHandler:
    def __init__(self):
        self.blocks = {}  # block_id -> data
        self.trash_blocks = {}  # block_id -> data (for soft-deleted blocks)
        self.trash_blocks_log_file = "blocks_trash_log.json"
        self.lock = threading.Lock()
        self.load_trash_blocks()

    def write_block(self, block_id, data):
        with self.lock:
            self.blocks[block_id] = data
            return hashlib.sha256(data.encode()).hexdigest()

    def read_block(self, block_id):
        with self.lock:
            return self.blocks.get(block_id, None)

    def delete_blocks(self, block_ids):
        with self.lock:
            for block_id in block_ids:
                if block_id in self.blocks:
                    self.trash_blocks[block_id] = self.blocks[block_id]
                    del self.blocks[block_id]
            self._save_trash_blocks()

    def recover_blocks(self, block_ids):
        with self.lock:
            for block_id in block_ids:
                if block_id in self.trash_blocks:
                    self.blocks[block_id] = self.trash_blocks[block_id]
                    del self.trash_blocks[block_id]
            self._save_trash_blocks()

    def _save_trash_blocks(self):
        with open(self.trash_blocks_log_file, 'w') as f:
            json.dump(self.trash_blocks, f, indent=4)

    def load_trash_blocks(self):
        self.trash_blocks = {}
        if os.path.exists(self.trash_blocks_log_file):
            try:
                with open(self.trash_blocks_log_file, 'r') as f:
                    self.trash_blocks = json.load(f)
            except json.JSONDecodeError:
                print("Warning: Corrupted blocks trash log, initializing empty trash.")

class DistributedFileSystem:
    def __init__(self, replica_count=3, block_size=5):
        self.file_handler = FileHandler()
        self.replica_manager = ReplicaManager(replica_count=replica_count)
        self.metadata_manager = MetadataManager()
        self.block_size = block_size

    def write_file(self, filename, content):
        metadata = self.metadata_manager.get_metadata(filename)
        expected_version = metadata["version"] if metadata else 0
        blocks = [content[i:i+self.block_size] for i in range(0, len(content), self.block_size)]
        block_ids = []
        replicas_map = {}
        checksums = {}
        for idx, block in enumerate(blocks):
            block_id = f'{filename}_block{idx}'
            checksum = self.file_handler.write_block(block_id, block)
            block_ids.append(block_id)
            replicas_map[block_id] = self.replica_manager.distribute_block(block_id)
            checksums[block_id] = checksum
        try:
            if metadata:
                self.metadata_manager.update_file(filename, block_ids, replicas_map, checksums, expected_version)
            else:
                self.metadata_manager.add_file(filename, block_ids, replicas_map, checksums)
            print(f"File '{filename}' written successfully.")
        except Exception as e:
            self.file_handler.delete_blocks(block_ids)  # Rollback on failure
            raise e

    def read_file(self, filename):
        metadata = self.metadata_manager.get_metadata(filename)
        if not metadata:
            return f"File '{filename}' not found."
        result = ''
        for block_id in metadata["block_ids"]:
            active_nodes = self.replica_manager.get_active_nodes_for_block(block_id)
            if not active_nodes:
                return f"Error: No active nodes for block {block_id}"
            block_data = self.file_handler.read_block(block_id)
            if block_data:
                current_checksum = hashlib.sha256(block_data.encode()).hexdigest()
                if current_checksum != metadata["checksums"].get(block_id):
                    return f"Error: Block {block_id} corrupted (checksum mismatch)."
                result += block_data
            else:
                return f"Error: Block {block_id} missing."
        return result

    def delete_file(self, filename):
        metadata = self.metadata_manager.get_metadata(filename)
        if not metadata:
            return f"File '{filename}' not found."
        if self.metadata_manager.delete_file(filename):
            self.file_handler.delete_blocks(metadata["block_ids"])
            for block_id in metadata["block_ids"]:
                for node, info in self.replica_manager.nodes.items():
                    if block_id in info["blocks"]:
                        info["blocks"].remove(block_id)
            self.replica_manager._save_log()
            print(f"File '{filename}' deleted successfully.")
        else:
            print(f"Error: Failed to delete file '{filename}'.")

    def recover_file(self, filename):
        if self.metadata_manager.recover_file(filename):
            metadata = self.metadata_manager.get_metadata(filename)
            self.file_handler.recover_blocks(metadata["block_ids"])
            for block_id in metadata["block_ids"]:
                active_nodes = self.replica_manager.get_active_nodes_for_block(block_id)
                if len(active_nodes) < self.replica_manager.replica_count:
                    try:
                        new_replicas = self.replica_manager.distribute_block(block_id)
                        metadata["replicas"][block_id] = new_replicas
                        self.metadata_manager._save_log()
                        print(f"Redistributed block {block_id} to {new_replicas}")
                    except Exception as e:
                        print(f"Warning: Failed to redistribute block {block_id}: {e}")
        else:
            print(f"Cannot recover file '{filename}'.")

    def show_distribution(self):
        print("Block Distribution Across Nodes:")
        for node, info in self.replica_manager.nodes.items():
            status = "Active" if info["active"] else "Crashed"
            print(f"{node} ({status}): {info['blocks']}")

    def simulate_crash(self, node_id):
        self.replica_manager.simulate_crash(node_id)

    def simulate_recovery(self, node_id):
        self.replica_manager.simulate_recovery(node_id)

def run_cli():
    dfs = DistributedFileSystem()
    print("Distributed File System Simulator")
    print("Commands: write <filename> <content>, read <filename>, delete <filename>, recover <filename>, show, crash <node_id>, recover_node <node_id>, exit")
    
    while True:
        try:
            cmd = shlex.split(input("> ").strip())
            if not cmd:
                continue
            action = cmd[0].lower()
            
            if action == "write" and len(cmd) >= 3:
                filename, content = cmd[1], " ".join(cmd[2:])
                dfs.write_file(filename, content)
            elif action == "read" and len(cmd) == 2:
                print(dfs.read_file(cmd[1]))
            elif action == "delete" and len(cmd) == 2:
                print(dfs.delete_file(cmd[1]))
            elif action == "recover" and len(cmd) == 2:
                dfs.recover_file(cmd[1])
            elif action == "show" and len(cmd) == 1:
                dfs.show_distribution()
            elif action == "crash" and len(cmd) == 2:
                dfs.simulate_crash(cmd[1])
            elif action == "recover_node" and len(cmd) == 2:
                dfs.simulate_recovery(cmd[1])
            elif action == "exit" and len(cmd) == 1:
                print("Exiting...")
                break
            else:
                print("Invalid command. Use: write <filename> <content>, read <filename>, delete <filename>, recover <filename>, show, crash <node_id>, recover_node <node_id>, exit")
        except Exception as e:
            print(f"Error: {e}")

if __name__ == "__main__":
    run_cli()