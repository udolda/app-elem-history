package http

import (
	"net/http"

	/*
  some proprietary packages
  */

	"github.com/go-chi/chi"
)

// Service новый http сервис.
type Service struct {
	di action.DIContainer
}

// NewService возвращает новый http.
func NewService(di action.DIContainer) http.Handler {
	hs := Service{di: di}
	return hs.newRouter()
}

func (hs Service) newRouter() chi.Router {
	r := chi.NewRouter()
	//http test
	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("welcome"))
	})
	http.ListenAndServe(":3000", r)

	return r
}
