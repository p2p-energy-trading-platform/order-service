package services

import transportgrpc "order-service/internal/transport/grpc"

func toStatus(err error) error {
	return transportgrpc.ToGRPCError(err)
}
