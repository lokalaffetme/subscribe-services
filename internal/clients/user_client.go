package clients

import (
	"context"
	"fmt"
	"time"

	userpb "TZ1/api/generation/users/v1/users"

	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type UserResponse struct {
	UserId      int64 `json:"user_id"`
	Role        int   `json:"role"`
	BlockStatus bool  `json:"block_status"`
}

type UserClient interface {
	GetUserById(ctx context.Context, userID int64) (*UserResponse, error)
	Close() error
}

type GRPCUserClient struct {
	conn   *grpc.ClientConn
	client userpb.UserProfileServiceClient
	token  string
}

func NewUserClient(addr, token string) (UserClient, error) {
	serviceConfig := `{"loadBalancingPolicy": "least_connection"}`
	retryOpts := []grpc_retry.CallOption{
		grpc_retry.WithMax(5),
		grpc_retry.WithBackoff(grpc_retry.BackoffLinear(150 * time.Millisecond)),
		grpc_retry.WithCodes(
			codes.Unavailable,
			codes.DeadlineExceeded,
			codes.ResourceExhausted,
		),
	}
	target := "dns:///" + addr
	conn, err := grpc.NewClient(target, grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithChainUnaryInterceptor(
			grpc_retry.UnaryClientInterceptor(retryOpts...),
		),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                15 * time.Second,
			Timeout:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, err
	}
	client := userpb.NewUserProfileServiceClient(conn)
	return &GRPCUserClient{
		conn:   conn,
		client: client,
		token:  token,
	}, nil
}

func (c *GRPCUserClient) Close() error {
	return c.conn.Close()
}

func (c *GRPCUserClient) GetUserById(ctx context.Context, userID int64) (*UserResponse, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "x-Token", c.token)

	resp, err := c.client.GetUserById(ctx, &userpb.GetUserRequest{
		Id: userID,
	})
	
	if err != nil {
		st, _ := status.FromError(err)
		return nil, fmt.Errorf("users service error: %s", st.Message())
	}

	return &UserResponse{
		UserId:      resp.Id,
		Role:        int(resp.Role),
		BlockStatus: resp.BlockTypeId != nil,
	}, nil
}
