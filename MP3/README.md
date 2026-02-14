# CS425 G88 MP3
## Instructions for use

0. Ensure that you are connected to campus VPN
1. Start up all 10 VMs in vSphere Client
2. Acquire a terminal into each VM via SSH. We personally prefer tmux, and have included our `fleet_mux_v2.sh` command. You'll probably have to change the NetID listed inside to your own though.
3. On the VMs, this repo is cloned to `/opt/gxx/mp3/`. `cd` into this directory.
4. `git pull` on each VM if required.
5. `go run *.go` to start up an instance of the server on each VM.
6. `join` is implicit.
7. You may interact with the server CLI as desired. A list of commands is included below.
8. When complete, use Ctrl-C to kill the server.

## Commands
```
----- node/network operations -----
join                                                        joins the network
leave                                                       leaves the network
list_self                                                   prints the networkID of the current node
list_mem                                                    lists members currently known to this node
list_mem_ids                                                lists members currently known to this node, as well as their position on the ring
liststore                                                   lists all the files currently stored on this node

----- file operations -----
ls (HyDFSfilename)                                          list all the nodes where HyDFSfilename is currently stored
create (localfilename) (HyDFSfilename)                      creates a file on the HyDFS with the contents of localfilename
append (localfilename) (HyDFSfilename)                      appends the contents of localfilename on the local disk to HyDFSfilename on the HyDFS
get (HyDFSfilename) (localfilename)                         creates a file on the local disk with the contents of HyDFSfilename
merge (HyDFSfilename)                                       initiate a network wide reconciliation for this particular file to guarantee replica consistency
multiappend (HyDFSfilename, vmI, ..., vmJ, lfI, ..., lfJ)   initiates appends on vmI...vmJ as though `append lfX HyDFSfilename` was run on vmX
getfromreplica (VMid) (HyDFSfilename) (localfilename)       creates a file on the local with the contents of HyDFSfilename retrieved from the specific VMid

----- secret functions -----
massload [size in KB] [quantity]                            loads from data/ the desired number of files onto the system for testing purposes
```