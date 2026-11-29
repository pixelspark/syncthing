// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

func TestSendBlocks(t *testing.T) {
	w, fcfg := newDefaultCfgWrapper(t)
	m := setupModel(t, w)
	defer cleanupModel(m)

	contents := []byte("local file contents")
	writeFile(t, fcfg.Filesystem(), "local", contents)
	must(t, m.ScanFolder(fcfg.ID))
	local, ok := m.testCurrentFolderFile(fcfg.ID, "local")
	if !ok {
		t.Fatal("local file was not scanned")
	}
	originalID, err := m.sdb.GetIndexID(fcfg.ID, protocol.LocalDeviceID)
	must(t, err)

	var conn *fakeConnection
	for _, enabled := range []bool{true, false, true} {
		var closed chan struct{}
		if conn != nil {
			m.mut.RLock()
			closed = m.closed[conn.ConnectionID()]
			m.mut.RUnlock()
		}
		fcfg.SendBlocks = enabled
		setFolder(t, w, fcfg)
		if conn != nil {
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("setting change did not reconnect peer")
			}
		}

		cc, _ := m.generateClusterConfig(device1)
		if len(cc.Folders) != 1 || !cc.Folders[0].IsRunning() {
			t.Fatal("folder must remain running")
		}
		for _, dev := range cc.Folders[0].Devices {
			if dev.ID != myID {
				continue
			}
			if enabled && dev.IndexID != originalID {
				t.Fatal("normal index ID was not restored")
			}
			if !enabled && (dev.IndexID != 0 || dev.MaxSequence != 0) {
				t.Fatal("disabled uploads must advertise an empty non-delta index")
			}
		}

		indexes := make(chan []protocol.FileInfo, 16)
		conn = newFakeConnection(device1, m)
		conn.folder = fcfg.ID
		conn.setIndexFn(func(_ context.Context, _ string, files []protocol.FileInfo) error {
			indexes <- files
			return nil
		})
		m.AddConnection(conn, protocol.Hello{})
		m.promoteConnections()
		must(t, m.ClusterConfig(conn, basicClusterConfig(device1, myID, fcfg.ID)))
		select {
		case files := <-indexes:
			if enabled && len(files) == 0 {
				t.Fatal("enabled uploads must advertise local files")
			}
			if !enabled && len(files) != 0 {
				t.Fatal("disabled uploads advertised local files")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no index received")
		}

		for _, temporary := range []bool{false, true} {
			response, err := m.Request(conn, &protocol.Request{
				Folder: fcfg.ID, Name: "local", Size: len(contents),
				Hash: local.Blocks[0].Hash, FromTemporary: temporary,
			})
			if !enabled {
				if err == nil || response != nil {
					t.Fatal("served a block while uploads were disabled")
				}
			} else if !temporary {
				must(t, err)
				if !bytes.Equal(response.Data(), contents) {
					t.Fatal("incorrect served contents")
				}
				response.Close()
			}
		}

		if enabled {
			continue
		}

		m.progressEmitter.mut.Lock()
		subscribed := len(m.progressEmitter.foldersByConns[device1]) != 0
		m.progressEmitter.mut.Unlock()
		if subscribed {
			t.Fatal("disabled uploads advertised temporary blocks")
		}

		// Downloads and local scanning continue, without publishing new availability.
		remoteContents := []byte("remote file contents")
		conn.addFile("remote", 0o644, protocol.FileInfoTypeFile, remoteContents)
		conn.sendIndexUpdate()
		deadline := time.After(5 * time.Second)
		for equalContents(fcfg.Filesystem(), "remote", remoteContents) != nil {
			select {
			case <-deadline:
				t.Fatal("downloads stopped while uploads were disabled")
			case <-time.After(10 * time.Millisecond):
			}
		}
		writeFile(t, fcfg.Filesystem(), "newlocal", contents)
		must(t, m.ScanFolder(fcfg.ID))
		if _, ok := m.testCurrentFolderFile(fcfg.ID, "newlocal"); !ok {
			t.Fatal("scanning stopped while uploads were disabled")
		}
		select {
		case <-indexes:
			t.Fatal("sent an index update while uploads were disabled")
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func TestSendBlocksClearsCachedAvailability(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	conn := newFakeConnection(device1, m)
	cached := protocol.FileInfo{
		Name: "remote", Size: 10, Sequence: 1,
		Version: protocol.Vector{}.Update(device1.Short()),
	}
	must(t, m.sdb.Update(f.ID, device1, []protocol.FileInfo{cached}))
	must(t, m.sdb.SetIndexID(f.ID, device1, 42))

	// The peer uses ordinary index handling: a zero remote index ID
	// invalidates even an already cached index from a previous connection.
	handler, err := newIndexHandler(conn, newDeviceDownloadState(), f.FolderConfiguration,
		m.sdb, f, &clusterConfigDeviceInfo{}, m.evLogger)
	must(t, err)
	must(t, handler.receive(nil, false, "Index", 0, 0))
	available, err := m.sdb.GetGlobalAvailability(f.ID, cached.Name)
	must(t, err)
	if len(available) != 0 {
		t.Fatal("peer still considers the disabled device a block source")
	}
	sequence, err := m.sdb.GetDeviceSequence(f.ID, device1)
	must(t, err)
	if sequence != 0 {
		t.Fatal("peer would request a delta instead of a full index on re-enable")
	}

	// Re-enabling uploads advertises the original ID. The receiver can
	// accept the full index and use the device as a source again.
	handler, err = newIndexHandler(conn, newDeviceDownloadState(), f.FolderConfiguration,
		m.sdb, f, &clusterConfigDeviceInfo{remote: protocol.Device{IndexID: 42}}, m.evLogger)
	must(t, err)
	must(t, handler.receive([]protocol.FileInfo{cached}, false, "Index", 0, 1))
	available, err = m.sdb.GetGlobalAvailability(f.ID, cached.Name)
	must(t, err)
	if len(available) != 1 || available[0] != device1 {
		t.Fatal("peer did not restore block availability")
	}
}
