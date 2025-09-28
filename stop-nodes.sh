#!/bin/bash
source bash-variables.sh
for i in $(seq 1 $NUM_NODES); do
  VM_IP="${NODE_IP[$i]}"
  echo "Stopping RaftServer on $VM_IP"
  sshpass -p "${DSV_PASS}" ssh dsv@"$VM_IP" \
    "pkill -f 'grpc.RaftServer' || echo 'No RaftServer process found on $VM_IP'"
done
