#!/bin/bash

# Nodes Configuration
NUM_NODES=3
JAR_NAME="raft-1.0-SNAPSHOT-jar-with-dependencies.jar"
JAR_PATH="target/${JAR_NAME}"

# Ports
BASE_PORT=50050
DEFAULT_DELAY=0

# SSH Configuration
SSH_USER="dsv"
DSV_PASS="dsv"
REMOTE_DIR="/home/dsv/raft"

# Node IPs
NODE_IP[1]="172.20.10.13"  # VM 1
NODE_IP[2]="172.20.10.14"   # VM 2
NODE_IP[3]="172.20.10.14"   # VM 2
NODE_IP[4]="172.20.10.3"   # VM 3
NODE_IP[5]="172.20.10.3"   # VM 3

# Node Port
for i in $(seq 1 $NUM_NODES); do
  NODE_PORT[$i]=$((${BASE_PORT} + $i))
done

# Nicknames (Optional, for logging purposes)
NODE_NICKNAME[1]="Node1"
NODE_NICKNAME[2]="Node2"
NODE_NICKNAME[3]="Node3"
NODE_NICKNAME[4]="Node4"
NODE_NICKNAME[5]="Node5"