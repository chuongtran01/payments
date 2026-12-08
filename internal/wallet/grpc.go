package wallet

import (
	"context"
	"fmt"

	walletv1 "github.com/chuongtran01/payments/gen/wallet/v1"
	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/platform/authn"
	"github.com/chuongtran01/payments/internal/platform/idempotency"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type GRPCServer struct {
	walletv1.UnimplementedWalletServiceServer
	svc  *Service
	keys *idempotency.Store
}

func NewGRPCServer(svc *Service, keys *idempotency.Store) *GRPCServer {
	return &GRPCServer{svc: svc, keys: keys}
}

func parseID(field, id string) (uuid.UUID, error) {
	wid, err := uuid.Parse(id)
	if err != nil {
		var v apperr.ValidationError
		v.Add(field, "must be a wallet ID")
		return uuid.Nil, v.Err()
	}
	return wid, nil
}

func toMoney(m Money) *walletv1.Money {
	return &walletv1.Money{
		AmountMinor: m.Amount,
		Currency:    m.Currency,
	}
}

func (s *GRPCServer) GetWallet(ctx context.Context, req *walletv1.GetWalletRequest) (*walletv1.GetWalletResponse, error) {
	wid, err := parseID("wallet_id", req.GetWalletId())
	if err != nil {
		return nil, err
	}
	account, err := s.svc.As(caller(ctx)).Wallet(ctx, wid)
	if err != nil {
		return nil, err
	}
	wallet := &walletv1.Wallet{
		Id:         account.ID.String(),
		Currency:   account.Currency,
		CreateTime: timestamppb.New(account.CreatedAt),
	}
	if account.OwnerID != nil {
		wallet.OwnerId = account.OwnerID.String()
	}
	return &walletv1.GetWalletResponse{Wallet: wallet}, nil
}

func (s *GRPCServer) GetBalance(ctx context.Context, req *walletv1.GetBalanceRequest) (*walletv1.GetBalanceResponse, error) {
	wid, err := parseID("wallet_id", req.GetWalletId())
	if err != nil {
		return nil, err
	}
	balance, err := s.svc.As(caller(ctx)).Balance(ctx, wid)
	if err != nil {
		return nil, err
	}
	return &walletv1.GetBalanceResponse{
		WalletId: balance.AccountID.String(),
		Balance: toMoney(Money{
			Amount:   balance.Balance,
			Currency: balance.Currency,
		}),
	}, nil
}

func (s *GRPCServer) Transfer(ctx context.Context, req *walletv1.TransferRequest) (*walletv1.TransferResponse, error) {
	key, err := transferKey(ctx, req)
	if err != nil {
		return nil, err
	}

	amount := Money{
		Amount:   req.GetAmount().GetAmountMinor(),
		Currency: req.GetAmount().GetCurrency(),
	}

	stored, err := s.keys.Run(ctx, key, func(tx pgx.Tx) (idempotency.Response, error) {
		tr, err := s.svc.As(caller(ctx)).WithTx(tx).Transfer(ctx, req.GetFromWalletId(), req.GetToWalletId(), amount)
		if err != nil {
			return idempotency.Response{}, err
		}

		body, err := proto.Marshal(&walletv1.TransferResponse{
			TransactionId: tr.TransactionID.String(),
			FromWalletId:  tr.From.String(),
			ToWalletId:    tr.To.String(),
			Amount:        toMoney(tr.Amount),
			CreateTime:    timestamppb.New(tr.CreatedAt),
		})
		return idempotency.Response{Status: int(codes.OK), Body: body}, err
	})

	if err != nil {
		return nil, err
	}

	if stored.Replayed {
		grpc.SetHeader(ctx, metadata.Pairs("idempotent-replayed", "true"))
	}

	resp := &walletv1.TransferResponse{}
	if err = proto.Unmarshal(stored.Body, resp); err != nil {
		return nil, fmt.Errorf("decode stored response: %w", err)
	}
	return resp, nil
}

func transferKey(ctx context.Context, req *walletv1.TransferRequest) (idempotency.Key, error) {
	user, ok := authn.UserID(ctx)
	if !ok {
		return idempotency.Key{}, authn.ErrMissingToken
	}
	if k := req.GetIdempotencyKey(); k == "" || len(k) > 255 {
		var v apperr.ValidationError
		v.Add("idempotency_key", "must be 1 to 255 characters")
		return idempotency.Key{}, v.Err()
	}
	// Deterministic: the same request always encodes to the same bytes.
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		return idempotency.Key{}, err
	}
	fp, err := idempotency.Fingerprint("gRPC", walletv1.WalletService_Transfer_FullMethodName, body)
	if err != nil {
		return idempotency.Key{}, err
	}
	return idempotency.Key{Scope: user.String(), Value: req.GetIdempotencyKey(), Fingerprint: fp}, nil
}
