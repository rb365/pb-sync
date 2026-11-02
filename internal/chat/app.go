package chat

import (
	"log"
	"net/http"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"pocketddp/internal/ddp"
	"pocketddp/internal/ui"
)

// Register builds the chat schema, DDP publications, and the /websocket route.
func Register(app core.App) *ddp.Server {
	srv := ddp.NewServer(app)
	srv.Publication(channelsPublication())
	srv.Publication(messagesPublication())
	registerMethods(srv)

	app.OnBootstrap().BindFunc(func(e *core.BootstrapEvent) error {
		if err := e.Next(); err != nil {
			return err
		}
		if err := ensureSchema(e.App); err != nil {
			return err
		}
		if err := ensureSuperuser(e.App); err != nil {
			log.Printf("superuser bootstrap: %v", err)
		}
		if err := seedIfEmpty(e.App); err != nil {
			return err
		}
		return nil
	})

	app.OnRecordAfterCreateSuccess(messagesCollection, channelsCollection).BindFunc(func(e *core.RecordEvent) error {
		srv.Dispatch(recordEvent("create", e.Record))
		return e.Next()
	})
	app.OnRecordAfterUpdateSuccess(messagesCollection, channelsCollection).BindFunc(func(e *core.RecordEvent) error {
		srv.Dispatch(recordEvent("update", e.Record))
		return e.Next()
	})
	app.OnRecordAfterDeleteSuccess(messagesCollection, channelsCollection).BindFunc(func(e *core.RecordEvent) error {
		srv.Dispatch(recordEvent("delete", e.Record))
		return e.Next()
	})

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		se.Router.GET("/websocket", func(e *core.RequestEvent) error {
			srv.Handle(e.Response, e.Request)
			return nil
		})
		se.Router.GET("/api/ddp", func(e *core.RequestEvent) error {
			return e.JSON(http.StatusOK, map[string]any{
				"protocol":  "ddp",
				"version":   "1",
				"websocket": "/websocket",
			})
		})
		dist, err := ui.Dist()
		if err != nil {
			log.Printf("desk ui: %v", err)
		} else {
			se.Router.GET("/{path...}", apis.Static(dist, true))
		}
		return se.Next()
	})

	return srv
}

func recordEvent(action string, rec *core.Record) ddp.Event {
	ev := ddp.Event{
		Action:     action,
		Collection: rec.Collection().Name,
		ID:         rec.Id,
	}
	switch ev.Collection {
	case messagesCollection:
		ev.Fields = messageFields(rec)
	case channelsCollection:
		ev.Fields = channelFields(rec)
	default:
		ev.Fields = map[string]any{}
	}
	return ev
}
