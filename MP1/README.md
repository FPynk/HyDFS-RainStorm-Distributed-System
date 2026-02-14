# CS 425 MP1

Distributed grep section
- grep functionality for log files across 10 VMs

## Run me!
Our VMs are as follows:
- fa25-cs425-8801.cs.illinois.edu
- fa25-cs425-8802.cs.illinois.edu
- fa25-cs425-8803.cs.illinois.edu
- fa25-cs425-8804.cs.illinois.edu
- fa25-cs425-8805.cs.illinois.edu
- fa25-cs425-8806.cs.illinois.edu
- fa25-cs425-8807.cs.illinois.edu
- fa25-cs425-8808.cs.illinois.edu
- fa25-cs425-8809.cs.illinois.edu
- fa25-cs425-8810.cs.illinois.edu

### Spooling up servers
On each of the above machines, perform the following:
1. `cd /opt/gxx/app` to enter the project root.
2. `git pull` to update the local mirror.
3. `./dgrep-server` to start our server utility.

### Client
On a machine that you desire to use as the client:
1. Navigate to the project root
2. `git pull` to update the local mirror.
3. `./dgrep -opts [options] -term (search query) -file (file format string)` to inquire with the servers. See below for information about the command structure.

### Command structure
There are three options that can be passed to `dgrep`:
1. `-opts (options)`. This is optional, and tells `dgrep` what `grep` options you would like for your query. To pass multiple options, use quotes as follows: `-opts -E -i -c`.
2. `-term (search query)`. This is required, and tells `dgrep` what to look for. If spaces are present in your search query, use quotes, similar to `grep`.
3. `-file (file format string)`. This is required, and tells `dgrep` what the file formats to look for look like, substituting the VM ID for `%d`. For example, to run on `vm1.log` through `vm10.log` on our 10 machines, one would pass this option `vm%d.log`. Files to search must be placed in the `data/` folder on the machine.

### Example command
To get the number of times that `bonilla` case-insensitively appears in `vmX.log` where `X` is the VM ID, run the following command after spooling up the servers:
```
./dgrep -opts -ci -term bonilla -file vm%d.log
```