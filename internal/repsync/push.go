package repsync

import (
	"fmt"

	"github.com/pocketbase/dbx"
)

// Push applies a batch of mutations in one SQLite transaction.
//
// lastMutationID advances in that same transaction as the mutation's
// effects, including when the mutator fails permanently and its effects
// are skipped. A pull therefore never observes an effect without the
// matching id, or an id without its effect.
func (e *Engine) Push(req PushRequest, userID string) (PushResult, error) {
	if req.PushVersion != 1 {
		return PushResult{}, &VersionError{Kind: "push"}
	}
	if req.SchemaVersion != SchemaVersion {
		return PushResult{}, &VersionError{Kind: "schema"}
	}
	if !validID(req.ClientGroupID) || !validID(req.ProfileID) {
		return PushResult{}, fmt.Errorf("%w: clientGroupID or profileID", ErrBadRequest)
	}
	if len(req.Mutations) > MaxMutations {
		return PushResult{}, fmt.Errorf("%w: too many mutations", ErrBadRequest)
	}
	for _, m := range req.Mutations {
		if !validID(m.ClientID) || m.Name == "" || m.ID < 1 {
			return PushResult{}, fmt.Errorf("%w: mutation identity", ErrBadRequest)
		}
	}

	var processed int
	err := e.transact(func(db dbx.Builder) error {
		group, err := ensureGroup(db, req.ClientGroupID, userID)
		if err != nil {
			return err
		}
		for _, m := range req.Mutations {
			did, err := processMutation(e, db, group.ID, req.ProfileID, m)
			if err != nil {
				return err
			}
			if did {
				processed++
			}
		}
		return nil
	})
	if err != nil {
		return PushResult{}, err
	}
	return PushResult{Processed: processed}, nil
}

func processMutation(e *Engine, db dbx.Builder, groupID, profileID string, m Mutation) (bool, error) {
	client, err := ensureClient(db, m.ClientID, groupID)
	if err != nil {
		return false, err
	}
	if m.ID <= client.LastMutationID {
		return false, nil
	}
	if m.ID > client.LastMutationID+1 {
		return false, ErrFuture
	}
	err = applyMutation(db, profileID, m)
	if err != nil {
		var pe *PermanentError
		if !asPermanent(err, &pe) {
			return false, err
		}
		if e != nil && e.log != nil {
			e.log("skipped permanent mutation error", "name", m.Name, "client", m.ClientID, "id", m.ID, "err", pe.Error())
		}
	}
	res, err := db.NewQuery(
		`UPDATE rep_client SET last_mutation_id = {:id} WHERE id = {:cid}`,
	).Bind(dbx.Params{"id": m.ID, "cid": m.ClientID}).Execute()
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n != 1 {
		return false, fmt.Errorf("lastMutationID update affected %d rows", n)
	}
	return true, nil
}

func asPermanent(err error, dest **PermanentError) bool {
	if err == nil {
		return false
	}
	pe, ok := err.(*PermanentError)
	if !ok {
		return false
	}
	*dest = pe
	return true
}
