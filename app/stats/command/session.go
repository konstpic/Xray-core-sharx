package command

import (
	"context"

	"github.com/xtls/xray-core/app/stats/command/sharx"
	"github.com/xtls/xray-core/features/stats"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type sessionServer struct {
	sharx.UnimplementedSessionServiceServer
	manager stats.Manager
}

func (s *sessionServer) ListSessions(ctx context.Context, r *sharx.ListRequest) (*sharx.ListResponse, error) {
	if r.GetEmail() == "" {
		return nil, status.Error(codes.InvalidArgument, "missing user")
	}
	m := s.manager.GetOnlineMap("user>>>" + r.Email + ">>>online")
	out := new(sharx.ListResponse)
	if m == nil {
		return out, nil
	}
	sessions, ok := m.(stats.SessionMap)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "session tracking unavailable")
	}
	for _, f := range sessions.Sessions() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out.Sessions = append(out.Sessions, &sharx.Session{
			Id: f.ID, Ip: f.IP, ConnectedAt: f.ConnectedAt,
			LastActivity: f.LastActivity.Load(), Uplink: f.Up.Load(),
			DownlinkPending: f.DownlinkPending.Load(), Downlink: f.Down.Load(),
		})
	}
	return out, nil
}
