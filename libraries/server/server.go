package server

import (
	"net"
	"net/http"
	"strings"

	"github.com/greymass/roborovski/libraries/encoding"
	"github.com/greymass/roborovski/libraries/enforce"
	"github.com/greymass/roborovski/libraries/logger"
)

type Config struct {
	PrintSyncEvery uint32
	Debug          bool
	LIBOnly        bool
	ReadOnly       bool
	PrintTiming    bool
	PrintOnlyGTE   int
	AcceptHTTP     bool
}

func SocketListen(socket string) net.Listener {

	if strings.HasSuffix(socket, ".sock") {
		unixListener, err := ListenUnix(socket)
		if err != nil {
			logger.Fatal("Listen failure (UNIX socket): %v", err)
		}
		return unixListener
	} else {
		tcpListener, err := net.Listen("tcp", socket)
		enforce.ENFORCE(err, "Listen failure (TCP)", socket)
		return tcpListener
	}
}

func GetRequestParams(r *http.Request) (map[string]interface{}, error) {
	ret := make(map[string]interface{}, 0)
	var err error
	for k := range r.URL.Query() { // first try REST
		if len(r.URL.Query()[k]) == 1 {
			ret[k] = r.URL.Query()[k][0]
		} else {
			assn := make([]interface{}, len(r.URL.Query()[k]))
			for i, v := range r.URL.Query()[k] {
				assn[i] = v
			}
			ret[k] = assn
		}
	}
	if len(ret) == 0 { // try body
		rdecoder := encoding.JSONiter.NewDecoder(r.Body)
		defer r.Body.Close()
		err = rdecoder.Decode(&ret)
	}
	return ret, err
}
