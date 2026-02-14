# part 0:
- ensure you're in project root

# part 1: generation
- in directory data/, for all X in 2 4 6 8 10, generate a file called "unittestX.log" that contains:
  - 10 lines of "CORRECT",
  - 7 lines of "2025-09-14",
  - 3 lines of "2025-09-15",
  - with any number of randomly generated numeric lines between

- in directory data/, for all X in 1 3 5 7 9, generate a file called "unittestX.log" that contains:
  - 10 lines of "correct",
  - 7 lines of "2024-08-14",
  - 3 lines of "2024-08-15",
  - with any number of randomly generated numeric lines between

- commit just the unittestX.logs with message and git push
- ssh into each of the vms and git pull to grab the new unit tests, and start up ./dgrep-server on everything except vm1

# part 2: testing from the client
- run ./dgrep -term "CORRECT" -file unittest%d.log
- verify that the output, less the total count line, contains 50 lines

- run ./dgrep -opt "-i" -term "correct" -file unittest%d.log
- verify that the output, less the total count line, contains 40 lines (50-10 for dead vm1)

- run ./dgrep -opt "-i" -term "correct" -file unittest%d.log
- verify that the output, less the total count line, contains 90 lines (100-10 for dead vm1)

- run ./dgrep -term "WRONG" -file unittest%d.log
- verify that the output, less the total count line, contains 0 lines

- run ./dgrep -opts "-ci" -term "CORRECT" -file unittest%d.log
- verify that the output, less the total count line, contains 11 lines (9 + 2 for the newline and count line)
- verify that the total count line reads 90 results

- run ./dgrep -opts "-P" -term "202\d-0\d-\d5" -file unittest%d.log
- verify that the output, less the total count line, contains 27 lines (30-3 for dead vm1)

- run ./dgrep -opts "-Pc" -term "202\d-0\d-\d5" -file unittest%d.log
- verify that the output, less the total count line, contains 11 lines (9 + 2 for the newline and count line)
- verify that the total count line reads 54 results