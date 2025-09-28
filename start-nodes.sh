#!/bin/bash
# Configurable variables
export _JAVA_OPTIONS=-Djava.net.preferIPv4Stack=true
export _JAVA_OPTIONS="$_JAVA_OPTIONS -Dio.grpc.DEBUG=true -Dio.netty.level=DEBUG"

source bash-variables.sh
RETRY_LIMIT=3
RETRY_DELAY=5

# Ensure sshpass is available
if ! command -v sshpass &> /dev/null; then
  echo "Error: sshpass not found. Please install it using 'sudo apt install sshpass'."
  exit 1
fi

start_node() {
  local node_id=$1
  local node_ip=$2
  local node_port=$3
  local retries=$4

  echo "Attempting to start node $node_id on ${node_ip}:${node_port} (Attempt $((RETRY_LIMIT - retries + 1)))"

  # Ensure the remote directory exists
  sshpass -p "${DSV_PASS}" ssh -o StrictHostKeyChecking=no "${SSH_USER}@${node_ip}" "mkdir -p ${REMOTE_DIR}" 2>/dev/null
  if [ $? -ne 0 ]; then
    echo "Failed to ensure directory on ${node_ip}. Retrying..."
    return 1
  fi

  # Copy the JAR to the remote machine
  sshpass -p "${DSV_PASS}" scp -o StrictHostKeyChecking=no "${JAR_PATH}" "${SSH_USER}@${node_ip}:${REMOTE_DIR}/" 2>/dev/null
  if [ $? -ne 0 ]; then
    echo "Failed to copy JAR to ${node_ip}. Retrying..."
    return 1
  fi

  # Start the node
  sshpass -p "${DSV_PASS}" ssh -o StrictHostKeyChecking=no "${SSH_USER}@${node_ip}" \
    "java -cp ${REMOTE_DIR}/${JAR_NAME} grpc.RaftServer ${node_id} ${node_ip} ${node_port} ${NUM_NODES} ${DEFAULT_DELAY} > ${REMOTE_DIR}/node${node_id}.log 2>&1 &" 2>/dev/null
  if [ $? -ne 0 ]; then
    echo "Failed to start node $node_id on ${node_ip}. Retrying..."
    return 1
  fi

  echo "Node $node_id started successfully on ${node_ip}:${node_port}"
  return 0
}

# Start nodes with retries
for i in $(seq 1 $NUM_NODES); do
  NODE_IP="${NODE_IP[$i]}"
   NODE_PORT="${NODE_PORT[$i]}"
  retry_count=$RETRY_LIMIT

  while [ $retry_count -gt 0 ]; do
    start_node $i $NODE_IP $NODE_PORT $retry_count
    if [ $? -eq 0 ]; then
      break
    fi
    retry_count=$((retry_count - 1))
    if [ $retry_count -gt 0 ]; then
      echo "Retrying in ${RETRY_DELAY} seconds..."
      sleep $RETRY_DELAY
    else
      echo "Node $i failed to start after $RETRY_LIMIT attempts."
    fi
  done
done

echo "All nodes started."