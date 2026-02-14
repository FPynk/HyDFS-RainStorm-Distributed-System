# CS425 G88 MP2

## Running instructions

1. Run `server.go` on each of your machines, one per VM. The command from the project root is `go run gossiper/server.go`. You can also use `bash dev_server.sh` in your root directory
2. Use any of the commands listed in the spec to interact with each VM (list is below).
3. Use `join` to connect to the network. We have set 8801 as our Introducer, so please `join` on that one first before joining any other nodes.
4. Use `leave` on any node to leave the network. `leave`ing the Introducer will result in no nodes being able to join.
5. Use Ctrl-C to kill a node.

## Supported commands
```
list_mem									print the current membership list
list_self									print the ID of the current node
join										join the network (it is ok for this command to be implicitly executed when the process starts, or you could implement the command explicitly)
leave										cleanly leave the network
display_suspects							list all the nodes that are currently marked as suspicious
switch (gossip|ping) (suspect|nosuspect)	this takes two parameters—it switches the current mechanism to gossip/ping (whichever is first parameter), and without or without suspicion (second parameter)
display_protocol							outputs [(gossip|ping), (suspect, nosuspect)] indicating the current protocol
bw										    display bytes/sec since first network join
```

## Defaults (tunable in code):
- CONFIG_UPDATE_INTVL_MS=100
- CONFIG_MSG_RETX_MS=500
- CONFIG_T_FAIL_MS=2000
- CONFIG_T_SUS_MS=1000
- CONFIG_T_CLEANUP_MS=1000
- CONFIG_INBOUND_DROP_RATE=0 (percent)

## Internode messaging reference

### Format
All messages sent abide by the single-byte format (opcode byte). `UPDATE`'s membership list response should be sent as a single datagram.

### `JOIN`
- **Recipient:** Random node
- **Expected response:** `GREETINGS` from the recipient
- **Opcode:** `0x00`
- **Notes:** As the recipient node is not guaranteed to be online at the time of sending, the sender should wait for some time (say, 0.1s) before sending a `JOIN` to another node.

### `GREETINGS`
- **Recipient:** Sender of `LEAVE`
- **Expected response:** None
- **Opcode:** `0x01`
- **Notes:** If sent in response to a `JOIN`, used to confirm membership in a network; if sent in response to a `LEAVE`, used to confirm departure from a network.

### `LEAVE`
- **Recipient:** Random node
- **Expected response:** `GOODBYE` from the recipient
- **Opcode:** `0x02`
- **Notes:** As the recipient node is not guaranteed to be online at the time of sending, the sender should wait for some time (say, 0.1s) before sending a `LEAVE` to another node.

### `GOODBYE`
- **Recipient:** Sender of `LEAVE`
- **Expected response:** None
- **Opcode:** `0x03`
- **Notes:** If sent in response to a `JOIN`, used to confirm membership in a network; if sent in response to a `LEAVE`, used to confirm departure from a network.

### `UPDATE`
- **Recipient:** Random node
- **Expected response:** `NEWLIST` followed by Membership list of the recipient
- **Opcode:** `0xFF`
- **Notes:** None

### `NEWLIST`
- **Recipient:** Sender of `UPDATE`
- **Expected response:** none
- **Opcode:** `0xFE`
- **Notes:** Since we are trying to send it in one datagram, this should not be longer than 64 KB (but we also only have 10 nodes, so this is unlikely to exceed 64 KB!).

### `UPDATEREQ` and `NEWLISTREQ`
Exist for the purpose of being forwarded for SWIM suspicion.