# cs425-g88-mp4

## Instructions for use

0. Ensure that you are connected to campus VPN
1. Start up all 10 VMs in vSphere Client
2. Acquire a terminal into each VM via SSH. We personally prefer tmux, and have included our `fleet_mux_v2.sh` command. You'll probably have to change the NetID listed inside to your own though.
3. On the VMs, this repo is cloned to `/opt/gxx/cs425_g88_mp4/`. `cd` into this directory.
4. `git pull` on each VM if required.
5. `go run . | tee log` to start up an instance of the server on each VM, and write its output to a file called `log`.6
6. The server, while it supports a CLI, prints so much progress information to the page that it may be untenable to use the command line. The commands are listed below.
7. When complete, use Ctrl-C to kill the server.

### Commands
```
rainstorm (see below for args)      start a new rainstorm job
kill_task (vmID) (PID)              kills the task with the provided PID on the specified VM
list_tasks                          lists out which tasks are currently running on all VMs
get-node (HyDFS filename) (local)   pulls a file with specified filename from HyDFS and copies it to the local disk under the specified local filename
```

### Rainstorm

The syntax for starting a Rainstorm job is as follows:

```
rainstorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> … <opNstages_exe> <opNstages_args> <hydfs_src_directory> <hydfs_dest_filename> <exactly_once> <autoscale_enabled> <INPUT_RATE> <LW> <HW>
```

For example, here is a rainstorm job that has:
- 2 stages
- 3 tasks per stage
- a first stage that filters for pattern M
- a second stage that takes the first, second, and third columns delimited by a comma
- operating on `datasets/dataset1.csv`
- writing results to a HyDFS file named `output`
- with exactly-once disabled (`0`)
- with autoscale enabled (`1`)
- with input rate `100` tuples/sec
- with low-water mark `50` tuples/sec
- with high-water mark `150` tuples/sec

```
rainstorm 2 3 ./taskprocess filter|-pattern|M transform|-fields|1,2,3|-delim|, datasets/dataset1.csv output 0 1 100 50 150
```

Autoscale will increase the number of tasks allocated to that specific stage if its tuples/sec rate drops below the low-water mark, and rationalise the number of tasks allocated to that stage if the tuples/sec rate rises above the high-water mark. The upper bound of tasks is limited to the number of physical VMs, which is 10 in our case, and a lower bound of 1 task.

Here's how to specify arguments to the tasks:
```
filter|-pattern|<substring>                                         passes only input that matches the pattern through to the next stage
transform|-fields|<csv field indices>|-delim|<field delimiter>      transforms the input string and passes its output to the next stage
aggregate|-key|<field index>|-delim|<field delimiter>               aggregates by key/value and passes the count to the next stage
```