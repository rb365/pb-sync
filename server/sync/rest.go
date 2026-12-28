package sync

import (
	"fmt"
	"slices"
)

// LockREST closes PocketBase's record API to everyone but superusers.
//
// With the engine on, reads go through queries and writes through methods,
// and that is where access is checked. PocketBase also serves every
// collection over REST (/api/collections/<name>/records, the realtime API,
// batch requests) according to the collection's API rules. A rule that lets a
// user in lets them past the methods, and the row they write reaches every
// subscriber through the change log like any other. So every non-system
// collection gets nil rules, which PocketBase reads as "superusers only" on
// all of those paths.
//
// Logging in, token refresh, password reset and email verification are not
// governed by these rules and keep working. Signing up through REST (the auth
// collection's create rule) and editing one's own record through REST do not:
// do them in a method, or list the collection in Options.OpenREST, whose rules
// are then left as they are and are the application's to get right.
//
// Start calls this. It only saves collections whose rules change, so calling
// it again is cheap; rules opened later, in the dashboard for instance, are
// closed again by the next call.
func (e *Engine) LockREST() error {
	if slices.Contains(e.opts.OpenREST, "*") {
		return nil
	}
	cols, err := e.app.FindAllCollections()
	if err != nil {
		return err
	}
	var locked []string
	for _, c := range cols {
		if c.System || slices.Contains(e.opts.OpenREST, c.Name) {
			continue
		}
		open := c.ListRule != nil || c.ViewRule != nil
		c.ListRule, c.ViewRule = nil, nil
		if !c.IsView() {
			open = open || c.CreateRule != nil || c.UpdateRule != nil || c.DeleteRule != nil
			c.CreateRule, c.UpdateRule, c.DeleteRule = nil, nil, nil
		}
		if c.IsAuth() {
			open = open || c.ManageRule != nil
			c.ManageRule = nil
		}
		if !open {
			continue
		}
		if err := e.app.Save(c); err != nil {
			return fmt.Errorf("close the REST API of %s: %w", c.Name, err)
		}
		locked = append(locked, c.Name)
	}
	if len(locked) > 0 {
		e.app.Logger().Info("pbsync: closed the REST record API to non-superusers", "collections", locked)
	}
	return nil
}
