# Key-Value-Timestamp Store

A small Go service that implements a **persistent key-value-timestamp store** using [bbolt](https://github.com/etcd-io/bbolt).  
It exposes simple JSON-based `PUT` and `GET` APIs that store and retrieve values based on both **key** and **timestamp**.

---

## Build & Run

```bash
go build -o kvstore
./kvstore -addr :8080 -db ./data.db
