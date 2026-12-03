package internal

import (
	"net/http"

	"github.com/greymass/roborovski/libraries/server"
)

type propertiesReader interface {
	GetPropertiesFromDB() (libNum, headNum uint32, err error)
}

func HandleHealth(indexes ActionIndexer, w http.ResponseWriter) {
	if indexes.IsBulkMode() {
		server.WriteError(w, http.StatusServiceUnavailable, "bulk sync in progress")
		return
	}
	if db, ok := indexes.(propertiesReader); ok {
		if _, _, err := db.GetPropertiesFromDB(); err != nil {
			server.WriteError(w, http.StatusServiceUnavailable, "store read failed")
			return
		}
	}
	server.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
