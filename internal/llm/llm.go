package llm

import (
	"context"
)

type Provider interface {
	Name() string
	GenerateMockup(ctx context.Context, prompt string, criteria []string) (string, string, []string, error)
	ValidateMockup(ctx context.Context, svg string, criteria []string) (string, string, error)
}

type Client struct {
	Providers []Provider
}

func NewClient(providers ...Provider) *Client {
	return &Client{Providers: providers}
}
