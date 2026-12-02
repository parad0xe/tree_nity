package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"tree_nity/src/exitcode"
	"tree_nity/src/lifecycle"
)

func main() {
	retcode := run(context.Background())
	os.Exit(retcode)
}

// run starts the server and prints its IPC identifier on stdout, then receives
// frames until SIGINT, SIGTERM, SIGPIPE, SIGHUP or the end of ctx. It returns
// exitcode.General for invalid arguments or startup and cleanup failures, and
// exitcode.IPC when receiving fails.
func run(ctx context.Context) (code int) {
	if len(os.Args) > 1 {
		logError("server:", errUnexpectedArguments)
		return exitcode.General
	}

	sigCtx, sigCancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM, syscall.SIGPIPE, syscall.SIGHUP)
	defer sigCancel()
	shutdown := lifecycle.NewGracefulShutdown(sigCtx.Done())

	app, err := newApplication()
	if err != nil {
		logError("server:", err)
		// A startup failure is a general error; IPC covers failures while communicating.
		return exitcode.General
	}
	defer func() {
		if err := app.drop(); err != nil {
			logError("server:", err)
			code = exitcode.General
		}
	}()

	if _, err := fmt.Fprintln(os.Stdout, app.inbound.IPCPath()); err != nil {
		logError("server:", fmt.Errorf("%w: %w", errPrintIPCPath, err))
		return exitcode.General
	}

	if c, err := app.run(ctx, shutdown); err != nil {
		if !errors.Is(err, context.Canceled) {
			logError("server:", err)
			return c
		}
	}

	return exitcode.Success
}

// logError writes a diagnostic line to stderr. A failed write is ignored
// because there is nowhere left to report it.
func logError(a ...any) {
	_, _ = fmt.Fprintln(os.Stderr, a...)
}
