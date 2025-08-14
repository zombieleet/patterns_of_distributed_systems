// Package ch02 implements a tiny TCP server used to demonstrate why write-ahead logging
// and transactions matter. The server keeps two JSON files (bos.json and pnq.json),
// each storing a single counter field {"widget": N}. Clients connect over TCP :1337 and
// send requests shaped as:
//
//	AMOUNT-OP-DEST[-CRASHMODE]
//
// Examples:
//
//	40-BOS-PNQ
//	25-PNQ-BOS-before-pnq
//
// Semantics:
//
//	OP is the source location ("BOS" or "PNQ"). The server moves AMOUNT from OP to the
//	other file, yielding opposite increments/decrements.
//
// Crash injection (optional 4th+ token, joined by '-'):
//
//	before-pnq     -> panic after BOS is fsynced, before PNQ is touched
//	after-truncate -> panic after PNQ is truncated, before PNQ write
//	before-sync    -> panic after PNQ write, before PNQ fsync
package ch02

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type fileContent struct {
	Widget int `json:"widget"`
}

type store struct {
	boston *os.File
	pnq    *os.File
}

func openStore() (*store, error) {
	wd, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	bostonPath := filepath.Join(wd, "/internal/ch02", "bos.json")
	pnqPath := filepath.Join(wd, "/internal/ch02", "pnq.json")

	bf, err := os.OpenFile(bostonPath, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		return nil, err
	}
	pf, err := os.OpenFile(pnqPath, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		return nil, err
	}
	return &store{boston: bf, pnq: pf}, nil
}

func (s *store) read() (fileContent, fileContent, error) {
	var bos, pnq fileContent

	if _, err := s.boston.Seek(0, 0); err != nil {
		return bos, pnq, err
	}
	bb, err := io.ReadAll(s.boston)
	if err != nil {
		return bos, pnq, err
	}
	if len(bb) > 0 {
		if err := json.Unmarshal(bb, &bos); err != nil {
			return bos, pnq, err
		}
	}

	if _, err := s.pnq.Seek(0, 0); err != nil {
		return bos, pnq, err
	}
	pb, err := io.ReadAll(s.pnq)
	if err != nil {
		return bos, pnq, err
	}
	if len(pb) > 0 {
		if err := json.Unmarshal(pb, &pnq); err != nil {
			return bos, pnq, err
		}
	}

	return bos, pnq, nil
}

func (s *store) write(bos, pnq fileContent) error {
	bb, err := json.Marshal(bos)
	if err != nil {
		return err
	}
	if _, err := s.boston.Seek(0, 0); err != nil {
		return err
	}
	if err := s.boston.Truncate(0); err != nil {
		return err
	}
	if _, err := s.boston.Write(bb); err != nil {
		return err
	}
	if err := s.boston.Sync(); err != nil {
		return err
	}

	pb, err := json.Marshal(pnq)
	if err != nil {
		return err
	}
	if _, err := s.pnq.Seek(0, 0); err != nil {
		return err
	}
	if err := s.pnq.Truncate(0); err != nil {
		return err
	}
	if _, err := s.pnq.Write(pb); err != nil {
		return err
	}
	return s.pnq.Sync()
}

func (s *store) writeCrash(bos, pnq fileContent, crash string) error {
	bb, err := json.Marshal(bos)
	if err != nil {
		return err
	}
	if _, err := s.boston.Seek(0, 0); err != nil {
		return err
	}
	if err := s.boston.Truncate(0); err != nil {
		return err
	}
	if _, err := s.boston.Write(bb); err != nil {
		return err
	}
	if err := s.boston.Sync(); err != nil {
		return err
	}

	if crash == "before-pnq" {
		panic("crash-before-pnq")
	}

	pb, err := json.Marshal(pnq)
	if err != nil {
		return err
	}
	if _, err := s.pnq.Seek(0, 0); err != nil {
		return err
	}
	if err := s.pnq.Truncate(0); err != nil {
		return err
	}

	if crash == "after-truncate" {
		panic("crash-after-truncate")
	}

	if _, err := s.pnq.Write(pb); err != nil {
		return err
	}

	if crash == "before-sync" {
		panic("crash-before-sync")
	}

	return s.pnq.Sync()
}

type server struct {
	store  *store
	prompt []byte
}

func newServer() (*server, error) {
	st, err := openStore()
	if err != nil {
		return nil, err
	}
	return &server{store: st, prompt: []byte("\n> ")}, nil
}

func Ch02_No_WAL() {
	ctx := context.Background()
	srv, err := newServer()
	if err != nil {
		log.Fatal(err)
	}
	if err := srv.listen(ctx); err != nil {
		log.Fatal(err)
	}
}

func (s *server) listen(ctx context.Context) error {
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{Port: 1337})
	if err != nil {
		return err
	}
	slog.Log(ctx, slog.LevelInfo, "Listening on port :1337")
	for {
		conn, err := ln.AcceptTCP()
		if err != nil {
			slog.Log(ctx, slog.LevelError, "Error accepting connection", "err", err)
			continue
		}
		cctx, _ := context.WithCancel(ctx)
		go s.handle(cctx, conn)
	}
}

func (s *server) handle(ctx context.Context, conn *net.TCPConn) {
	defer conn.Close()

	buf := make([]byte, 1024)

	for {
		buf = buf[:cap(buf)]
		if _, err := conn.Write(s.prompt); err != nil {
			slog.Log(ctx, slog.LevelError, "Cannot write prompt", "err", err)
			return
		}

		n, err := conn.Read(buf)
		if errors.Is(err, io.EOF) {
			slog.Log(ctx, slog.LevelInfo, "client closed connection", "remote", conn.RemoteAddr().String())
			return
		}
		if err != nil {
			slog.Log(ctx, slog.LevelError, "Error reading from client", "err", err)
			continue
		}

		line := bytes.TrimSpace(buf[:n])
		parts := bytes.Split(line, []byte{'-'})
		if len(parts) < 3 {
			_, _ = conn.Write([]byte("Bad request format, use 40-BOS-PNQ[-CRASHMODE]"))
			continue
		}

		widget, err := strconv.Atoi(string(parts[0]))
		if err != nil {
			_, _ = conn.Write([]byte("Bad request format, use 40-BOS-PNQ[-CRASHMODE]"))
			continue
		}

		op := string(parts[1])
		crash := ""
		if len(parts) >= 4 {
			toks := make([]string, 0, len(parts)-3)
			for _, p := range parts[3:] {
				toks = append(toks, string(p))
			}
			crash = strings.Join(toks, "-")
		}

		bos, pnq, err := s.store.read()
		if err != nil {
			slog.Log(ctx, slog.LevelError, "read store", "err", err)
			_, _ = conn.Write([]byte("Error: read store"))
			continue
		}

		switch op {
		case "BOS":
			bos.Widget -= widget
			pnq.Widget += widget
		case "PNQ":
			pnq.Widget -= widget
			bos.Widget += widget
		default:
			_, _ = conn.Write([]byte("Bad request format, use 40-BOS-PNQ[-CRASHMODE]"))
			continue
		}

		if crash == "" {
			if err := s.store.write(bos, pnq); err != nil {
				slog.Log(ctx, slog.LevelError, "write store", "err", err)
				_, _ = conn.Write([]byte("Error: Cannot update changes"))
				continue
			}
		} else {
			if err := s.store.writeCrash(bos, pnq, crash); err != nil {
				slog.Log(ctx, slog.LevelError, "write store crash", "err", err)
				_, _ = conn.Write([]byte("Error: Cannot update changes"))
				continue
			}
		}

		_, _ = conn.Write([]byte("OK"))
	}
}
