// Package command implements the command layer: argument validation, TTL and
// CAS semantics on top of the storage engine.
//
// It is transport-agnostic: internal/resp produces Request values and
// internal/server hands them to a Handler. The M1a command set is SET, GET,
// DEL, EXISTS, EXPIRE and TTL; CAS is the primitive used by the M2.5
// applications.
//
// Status: placeholder (M1a). Only the boundary types are defined for now.
package command

import "shalekv/internal/resp"

// Command names. Only these are in scope for M1a.
const (
	CmdSet    = "SET"
	CmdGet    = "GET"
	CmdDel    = "DEL"
	CmdExists = "EXISTS"
	CmdExpire = "EXPIRE"
	CmdTTL    = "TTL"
	CmdCAS    = "CAS"
	CmdPing   = "PING"
)

// Request is one decoded command invocation.
type Request struct {
	Name string
	Args [][]byte
}

// Handler executes a Request and returns a RESP reply. Protocol and command
// errors are returned as RESP error values, not Go errors.
type Handler interface {
	Execute(Request) resp.Value
}
