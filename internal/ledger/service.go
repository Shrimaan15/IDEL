package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

type Store interface {
	CreateAccount(context.Context, string, domain.CreateAccountRequest) (domain.Account, error)
	GetAccount(context.Context, string, string) (domain.Account, error)
	Post(context.Context, string, string, domain.PostRequest) (domain.PostResult, error)
	PostWithRequestHash(context.Context, string, string, domain.PostRequest, string) (domain.PostResult, error)
	Balance(context.Context, string, string) (domain.Balance, error)
	AccountBalance(context.Context, string, string) (domain.AccountBalance, error)
	PostJournalEntry(context.Context, string, domain.JournalCommand) (domain.JournalEntry, error)
	ReverseJournalEntry(context.Context, string, string) (domain.JournalEntry, error)
	ReverseJournalEntryWithKey(context.Context, string, string, string) (domain.JournalEntry, error)
	GetJournalEntry(context.Context, string, string) (domain.JournalEntry, error)
	VerifyLedgerInvariants(context.Context) (domain.LedgerAuditReport, error)
}

type Service struct {
	store Store
}

func NewService(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) CreateAccount(ctx context.Context, clientID string, req domain.CreateAccountRequest) (domain.Account, error) {
	if s.store == nil {
		return domain.Account{}, errors.New("ledger store is required")
	}
	if err := domain.ValidateCreateAccountRequest(req); err != nil {
		return domain.Account{}, err
	}
	return s.store.CreateAccount(ctx, clientID, req)
}

func (s *Service) Post(ctx context.Context, clientID, key string, req domain.PostRequest) (domain.PostResult, error) {
	if s.store == nil {
		return domain.PostResult{}, errors.New("ledger store is required")
	}
	if err := domain.ValidatePostRequest(req); err != nil {
		return domain.PostResult{}, fmt.Errorf("validate posting: %w", err)
	}
	return s.store.Post(ctx, clientID, key, req)
}

func (s *Service) PostWithRequestHash(ctx context.Context, clientID, key string, req domain.PostRequest, requestHash string) (domain.PostResult, error) {
	if s.store == nil {
		return domain.PostResult{}, errors.New("ledger store is required")
	}
	if err := domain.ValidatePostRequest(req); err != nil {
		return domain.PostResult{}, fmt.Errorf("validate posting: %w", err)
	}
	return s.store.PostWithRequestHash(ctx, clientID, key, req, requestHash)
}

func (s *Service) GetAccount(ctx context.Context, clientID, accountID string) (domain.Account, error) {
	if s.store == nil {
		return domain.Account{}, errors.New("ledger store is required")
	}
	return s.store.GetAccount(ctx, clientID, accountID)
}

func (s *Service) Balance(ctx context.Context, clientID, accountID string) (domain.Balance, error) {
	if s.store == nil {
		return domain.Balance{}, errors.New("ledger store is required")
	}
	return s.store.Balance(ctx, clientID, accountID)
}

func (s *Service) AccountBalance(ctx context.Context, clientID, accountID string) (domain.AccountBalance, error) {
	if s.store == nil {
		return domain.AccountBalance{}, errors.New("ledger store is required")
	}
	return s.store.AccountBalance(ctx, clientID, accountID)
}

func (s *Service) PostJournalEntry(ctx context.Context, clientID string, command domain.JournalCommand) (domain.JournalEntry, error) {
	if s.store == nil {
		return domain.JournalEntry{}, errors.New("ledger store is required")
	}
	if _, err := domain.ValidateBalancedPostings(command.Postings); err != nil {
		return domain.JournalEntry{}, err
	}
	return s.store.PostJournalEntry(ctx, clientID, command)
}

func (s *Service) ReverseJournalEntry(ctx context.Context, clientID, journalEntryID string) (domain.JournalEntry, error) {
	if s.store == nil {
		return domain.JournalEntry{}, errors.New("ledger store is required")
	}
	return s.store.ReverseJournalEntry(ctx, clientID, journalEntryID)
}

func (s *Service) ReverseJournalEntryWithKey(ctx context.Context, clientID, journalEntryID, key string) (domain.JournalEntry, error) {
	if s.store == nil {
		return domain.JournalEntry{}, errors.New("ledger store is required")
	}
	return s.store.ReverseJournalEntryWithKey(ctx, clientID, journalEntryID, key)
}

func (s *Service) GetJournalEntry(ctx context.Context, clientID, journalEntryID string) (domain.JournalEntry, error) {
	if s.store == nil {
		return domain.JournalEntry{}, errors.New("ledger store is required")
	}
	return s.store.GetJournalEntry(ctx, clientID, journalEntryID)
}

func (s *Service) VerifyLedgerInvariants(ctx context.Context) (domain.LedgerAuditReport, error) {
	if s.store == nil {
		return domain.LedgerAuditReport{}, errors.New("ledger store is required")
	}
	return s.store.VerifyLedgerInvariants(ctx)
}
