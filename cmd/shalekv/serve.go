package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"shalekv/internal/command"
	"shalekv/internal/server"
	"shalekv/internal/storage"
)

// serve 在 addr 上启动 RESP 服务，阻塞到 SIGINT/SIGTERM 或监听器致命错误。
// 引擎由 main 持有，main 的 defer 负责最终 Close；这里只负责优雅关闭连接，
// 保证关闭顺序是“先停服务、再 flush 引擎”。
func serve(db *storage.Engine, addr string) error {
	srv, err := server.New(server.Config{
		Addr:    addr,
		Handler: command.NewExecutor(db),
	})
	if err != nil {
		return err
	}
	fmt.Printf("shalekv RESP server listening on %s\n", srv.Addr())

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve() }()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		fmt.Printf("received %s, shutting down\n", sig)
		if err := srv.Close(); err != nil {
			return err
		}
		return <-errCh
	}
}
