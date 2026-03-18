# Testing object stores

## System Requirements

* Linux (not tested on other OS)
* Docker + Compose plugin
* Go SDK >=1.25.5 (can be installed via mise)
* Python package `tcconfig` for network tests

### Test list

Garage:
* TestStopZone
* TestMultipartBreak
* TestInodesCount
* TestMultipartInodes
* TestFileSizeOverhead
* TestUploadSpeed
* TestNetworkDelay
* TestPacketLoss
* TestPacketReorder
* TestReplication

Seaweed:
* TestStopZone
* TestMultipartBreak
* TestNetworkDelay
* TestPacketLoss
* TestPacketReorder
* TestReplication

## Running

```bash
go test -v ./testsdk/garage -count=1 -run <test name>
# OR
go test -v ./testsdk/seaweed -count=1 -run <test name>
```
