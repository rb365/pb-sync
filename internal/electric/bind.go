package electric

import (
	"github.com/pocketbase/pocketbase/core"
)

// Bind installs the shape log and the /v1/shape routes.
//
// Record changes are appended inside the save/delete execute hook so a
// rolled-back write does not publish. Live readers are woken from the
// after-success hooks, which PocketBase runs only after commit.
func Bind(app core.App, svc *Service) {
	app.OnBootstrap().BindFunc(func(e *core.BootstrapEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		return svc.EnsureTables(e.App)
	})

	app.OnRecordCreateExecute().BindFunc(func(e *core.RecordEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		return svc.LogRecord(e.App, "insert", e.Record, nil)
	})

	app.OnRecordUpdateExecute().BindFunc(func(e *core.RecordEvent) error {
		old := e.Record.Original()
		if err := e.Next(); err != nil {
			return err
		}
		return svc.LogRecord(e.App, "update", e.Record, old)
	})

	app.OnRecordDeleteExecute().BindFunc(func(e *core.RecordEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		return svc.LogRecord(e.App, "delete", e.Record, e.Record)
	})

	wake := func(e *core.RecordEvent) error {
		svc.Hub.Notify()
		return e.Next()
	}
	app.OnRecordAfterCreateSuccess().BindFunc(wake)
	app.OnRecordAfterUpdateSuccess().BindFunc(wake)
	app.OnRecordAfterDeleteSuccess().BindFunc(wake)

	app.OnServe().BindFunc(func(e *core.ServeEvent) error {
		// Shape responses are not gzipped. Long-poll and SSE need to flush,
		// and a compressing middleware would buffer the live stream.
		e.Router.GET("/v1/shape", func(re *core.RequestEvent) error {
			svc.ServeHTTP(re.Response, re.Request, re.App)
			return nil
		})
		e.Router.POST("/v1/shape", func(re *core.RequestEvent) error {
			svc.ServeHTTP(re.Response, re.Request, re.App)
			return nil
		})
		e.Router.DELETE("/v1/shape", func(re *core.RequestEvent) error {
			svc.ServeHTTP(re.Response, re.Request, re.App)
			return nil
		})
		return e.Next()
	})
}
