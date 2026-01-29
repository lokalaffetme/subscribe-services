package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type BillingClient interface {
	WithdrawForSubscription(ctx context.Context, userID int64, amount float64, planID int64, idempotencyKey string) error
}

type ServiceConfig struct {
	URL   string
	Token string
}

type HTTPBillingClient struct {
	client *http.Client
	config ServiceConfig
}

func NewHTTPBillingClient(url string, token string) *HTTPBillingClient {
	httpClient := &http.Client{
		Timeout: 5 * time.Second,
	}

	cfg := ServiceConfig{
		URL:   url,
		Token: token,
	}

	return &HTTPBillingClient{
		client: httpClient,
		config: cfg,
	}
}

func (c *HTTPBillingClient) WithdrawForSubscription(ctx context.Context, userID int64, amount float64, planID int64, idempotencyKey string) error {
	url := fmt.Sprintf("%s/accounts/%d/withdraw/subscriptions", c.config.URL, userID)

	reqBody := map[string]interface{}{
		"idempotency_key": idempotencyKey,
		"amount":          amount,
		"plan_id":         planID,
	}

	jsonBody, _ := json.Marshal(reqBody)
	req, _ := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-Token", c.config.Token)

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("billing service request fail: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("billing service error: status %d", resp.StatusCode)
	}
	return nil
}
