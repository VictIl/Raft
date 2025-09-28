#!/bin/bash

# Configurable variables
source bash-variables.sh
SLEEP_TIME=2

# Join nodes via REST API
for i in $(seq 2 "$NUM_NODES"); do
  PREV_NODE_IP="${NODE_IP[$((i - 1))]}"
  PREV_NODE_PORT="${NODE_PORT[$((i - 1))]}"

  CURR_NODE_IP="${NODE_IP[$i]}"
  CURR_NODE_PORT="${NODE_PORT[$i]}"

 echo "Node $i joining Node $((i - 1))"
 curl -X POST "http://${CURR_NODE_IP}:$((CURR_NODE_PORT + 1000))/join/${PREV_NODE_IP}/${PREV_NODE_PORT}" 2>/dev/null
 sleep $SLEEP_TIME

done


## Set delay for Nodes
#echo "Setting delay"
#curl -X POST "http://${NODE_IP[2]}:$((${BASE_PORT} + 2 + 1000))/setDelay?delay=1000"
#
## Kill Node 2
#echo "Killing Node 2"
#curl -X POST "http://${NODE_IP[2]}:$((BASE_PORT + 2 + 1000))/kill"
#sleep $SLEEP_TIME
#
## Set variable on Node 4
#echo "Setting variable 'key=testKey' and 'value=testValue' on Node 4"
#curl -X POST "http://${NODE_IP[4]}:${BASE_PORT+4+1000}/setVariable?key=testKey&value=testValue"
#
## Example: Getting status of Node 1
#echo "Getting status of Node 1"
#curl -X GET "http://${NODE_IP[1]}:$((BASE_PORT + 1 + 1000))/getStatus"
#
## Revive Node 2
#echo "Reviving Node 2"
#curl -X POST "http://${NODE_IP[2]}:$((BASE_PORT + 2 + 1000))/revive"
#sleep $SLEEP_TIME
#
# Check the status of Node 2 after revival
echo "Getting status of Node 2 after revival"
curl -X GET "http://${NODE_IP[2]}:$((NODE_PORT[2] + 1000))/getStatus"