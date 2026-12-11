package idempotency

import (
	"testing"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

func TestHashRequestIgnoresPostingOrder(t *testing.T) {
	first := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: "a", Direction: domain.Debit, Amount: 100},
			{AccountID: "b", Direction: domain.Credit, Amount: 100},
		},
	}
	second := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: "b", Direction: domain.Credit, Amount: 100},
			{AccountID: "a", Direction: domain.Debit, Amount: 100},
		},
	}
	firstHash, err := HashRequest(first)
	if err != nil {
		t.Fatal(err)
	}
	secondHash, err := HashRequest(second)
	if err != nil {
		t.Fatal(err)
	}
	if firstHash != secondHash {
		t.Fatalf("semantically identical requests have different hashes: %s != %s", firstHash, secondHash)
	}
}

func TestHashRequestChangesWhenAmountChanges(t *testing.T) {
	request := domain.PostRequest{Currency: "USD", Entries: []domain.RequestPosting{
		{AccountID: "a", Direction: domain.Debit, Amount: 100},
		{AccountID: "b", Direction: domain.Credit, Amount: 100},
	}}
	first, err := HashRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	request.Entries[0].Amount++
	second, err := HashRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("different requests produced the same hash")
	}
}
