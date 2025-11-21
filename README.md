# Distributed File System Simulator

## Overview
This project simulates a simplified distributed file system with:
- File chunking and metadata tracking
- Block replication across multiple nodes
- File writing and reading simulation
- Node-wise block distribution reporting

## Features
- Configurable number of replicas and nodes
- Simulated fault tolerance via block replication
- Easy-to-extend Python class

## Requirements
- Python 3.x

## Usage
```bash
python simulator.py
```

## Output
- Writes a file in chunks
- Distributes each chunk to randomly chosen nodes
- Reads back the full file
- Prints node-wise block storage
