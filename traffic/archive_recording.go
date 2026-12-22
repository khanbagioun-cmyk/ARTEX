package traffic

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// ErrTaskArchiveRecordingClosed means new evidence was deliberately not
// recorded because its archive snapshot/finalization boundary was active.
var ErrTaskArchiveRecordingClosed = errors.New("task archive is finalizing; new evidence was not recorded")

type archiveRecordingHold struct {
	hosts map[string]struct{}
	// recoveryArchiveID keeps recording closed when archive deletion still needs
	// journal recovery after a failed Traffic commit.
	recoveryArchiveID int64
}

// HoldTaskArchiveRecording closes the exact ownership boundary used by task
// export. Call it before ExportTaskArchive and hold it through deletion commit
// or rollback. wmu drains admitted writes before the hold is installed; later
// task-owned writes and unowned captures on exported hosts are rejected rather
// than silently falling between the archive and its hot-store deletion. If an
// already committed archive needs recovery, the returned release callback
// leaves the hold in place until RecoverHostDeleteStages resolves that journal.
func (t *Traffic) HoldTaskArchiveRecording(taskID int64, hosts []string) (func(), error) {
	if t == nil || t.db == nil {
		return nil, errors.New("traffic recording store unavailable")
	}
	if taskID <= 0 {
		return nil, errors.New("task id must be positive")
	}
	owner := strconv.FormatInt(taskID, 10)
	hold := &archiveRecordingHold{hosts: make(map[string]struct{})}
	for _, host := range uniqueArchiveHosts(hosts) {
		hold.hosts[host] = struct{}{}
	}
	t.wmu.Lock()
	if t.archiveRecording == nil {
		t.archiveRecording = make(map[string]*archiveRecordingHold)
	}
	if _, exists := t.archiveRecording[owner]; exists {
		t.wmu.Unlock()
		return nil, fmt.Errorf("task %d already has an active archive recording hold", taskID)
	}
	t.archiveRecording[owner] = hold
	t.wmu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			t.wmu.Lock()
			if t.archiveRecording[owner] == hold && hold.recoveryArchiveID == 0 {
				delete(t.archiveRecording, owner)
			}
			t.wmu.Unlock()
		})
	}, nil
}

// finishArchiveRecordingRecovery requires wmu. Only the archive whose committed
// deletion failed can retain and later close this hold.
func (t *Traffic) finishArchiveRecordingRecovery(archiveID, taskID int64) {
	if archiveID <= 0 || taskID <= 0 {
		return
	}
	owner := strconv.FormatInt(taskID, 10)
	if hold := t.archiveRecording[owner]; hold != nil && hold.recoveryArchiveID == archiveID {
		delete(t.archiveRecording, owner)
	}
}

// archiveRecordingError requires wmu, so its decision is atomic with the
// start of every durable exchange write and with installing the archive hold.
func (t *Traffic) archiveRecordingError(taskID, host string) error {
	owner := strings.TrimSpace(taskID)
	if owner != "" {
		if t.archiveRecording[owner] != nil {
			return ErrTaskArchiveRecordingClosed
		}
		return nil
	}
	host = strings.ToLower(strings.TrimSpace(host))
	for _, hold := range t.archiveRecording {
		if _, blocked := hold.hosts[host]; blocked {
			return ErrTaskArchiveRecordingClosed
		}
	}
	return nil
}
