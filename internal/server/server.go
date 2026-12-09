// Package server owns the network side of shalekv: listener, connection
// lifecycle, RESP framing and command dispatch.
//
// It deliberately does not understand storage or command semantics; it wires
// internal/resp to a command.Handler. The implementation is planned for M1a
// and will use a self-written event loop (no Redis or web framework, per the
// project constraints).
//
// Status: placeholder (M1a).
package server

import (
	"errors"

	"shalekv/internal/command"
	"shalekv/internal/storage"
)

// ErrNotImplemented is returned until the M1a server lands.
var ErrNotImplemented = errors.New("server: not implemented (planned M1a)")

// Config is the static server configuration.
type Config struct {
	// Addr is the TCP listen address, for example ":6379".
	Addr string
	// Engine is the local storage engine shared by all connections.
	Engine *storage.Engine
	// Handler executes decoded commands.
	Handler command.Handler
}

// Server is a RESP server. The zero value is not usable; call New.
type Server struct {
	cfg Config
}

// New returns a Server bound to cfg.
func New(cfg Config) *Server {
	return &Server{cfg: cfg}
}

// Serve listens on cfg.Addr and serves until Close is called.
//
// TODO(M1a): accept loop, per-connection goroutine, RESP framing, dispatch.
func (s *Server) Serve() error {
	_ = s
	return ErrNotImplemented
}

// Close stops the listener and closes active connections.
func (s *Server) Close() error {
	return nil
}
