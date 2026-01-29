package http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"TZ1/internal/config"
	"TZ1/internal/repository"
	"TZ1/internal/service"
)

type Server struct {
	cfg        *config.Config
	mux        *http.ServeMux
	planRepo   repository.PlanRepository
	subscrRepo repository.SubscriptionRepository

	subscriptionService *service.SubscriptionCreator

	muSubscrRate   sync.Mutex
	subscrLastCall map[int64]time.Time
}

func NewServer(cfg *config.Config, planRepo repository.PlanRepository, subscrRepo repository.SubscriptionRepository, subsService *service.SubscriptionCreator) *Server {
	s := &Server{
		cfg:                 cfg,
		mux:                 http.NewServeMux(),
		planRepo:            planRepo,
		subscrRepo:          subscrRepo,
		subscriptionService: subsService,
		subscrLastCall:      make(map[int64]time.Time),
	}

	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.mux.Handle("/api/1.0.0/plans", s.withAuth(http.HandlerFunc(s.handleGetPlans)))
	s.mux.Handle("/api/1.0.0/subscriptions/", s.withAuth(http.HandlerFunc(s.handleGetUserSubscriptions)))
	s.mux.Handle("/api/1.0.0/subscriptions", s.withAuth(http.HandlerFunc(s.handleCreateSubscription)))
}

func (s *Server) withAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-Token") != s.cfg.Tokens.InternalAPI {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) Run() error {
	addr := ":" + strconv.Itoa(s.cfg.HTTP.Port)
	return http.ListenAndServe(addr, s.mux)
}

func (s *Server) handleGetPlans(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	ctx := r.Context()
	plans, err := s.planRepo.GetAll(ctx)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get plans: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(plans); err != nil {
		http.Error(w, fmt.Sprintf("failed to encode response: %v", err), http.StatusInternalServerError)
		return
	}
}

func (s *Server) handleGetUserSubscriptions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	const prefix = "/api/1.0.0/subscriptions/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.Error(w, http.StatusText(http.StatusNotFound), http.StatusNotFound)
		return
	}

	userIDStr := strings.TrimPrefix(r.URL.Path, prefix)
	if userIDStr == "" {
		http.Error(w, "user_id is required", http.StatusBadRequest)
		return
	}

	userID, err := strconv.ParseInt(userIDStr, 10, 64)
	if err != nil {
		http.Error(w, "invalid user_id", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	subs, err := s.subscrRepo.GetByUserID(ctx, userID)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get subscriptions: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(subs); err != nil {
		http.Error(w, fmt.Sprintf("failed to encode response: %v", err), http.StatusInternalServerError)
		return
	}
}

type createSubscriptionRequest struct {
	UserID int64 `json:"user_id"`
	PlanID int64 `json:"plan_id"`
}

func (s *Server) handleCreateSubscription(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	var req createSubscriptionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}

	if req.UserID == 0 || req.PlanID == 0 {
		http.Error(w, "user_id and plan_id are required", http.StatusBadRequest)
		return
	}

	now := time.Now()
	s.muSubscrRate.Lock()
	last, ok := s.subscrLastCall[req.UserID]
	if ok && now.Sub(last) < time.Second {
		s.muSubscrRate.Unlock()
		http.Error(w, "too many subscription requests for this user_id, try later", http.StatusTooManyRequests)
		return
	}
	s.subscrLastCall[req.UserID] = now
	s.muSubscrRate.Unlock()

	ctx := r.Context()
	sub, err := s.subscriptionService.Execute(ctx, req.UserID, req.PlanID)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to create subscription: %v", err), http.StatusBadRequest)
		return
	}

	resp := map[string]interface{}{
		"subscription_id": sub.ID,
		"plan_id":         sub.PlanID,
		"end_date":        sub.EndDate,
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, fmt.Sprintf("failed to encode response: %v", err), http.StatusInternalServerError)
		return
	}
}
