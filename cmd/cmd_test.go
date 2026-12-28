package cmd

import (
	"testing"

	"github.com/dutchcoders/transfer.sh/server/storage"
	"github.com/urfave/cli/v2"
)

func TestS3CredentialsTypeDefaultsToLegacy(t *testing.T) {
	for _, flag := range globalFlags {
		stringFlag, ok := flag.(*cli.StringFlag)
		if !ok || stringFlag.Name != "s3-credentials-type" {
			continue
		}
		if stringFlag.Value != storage.S3CredentialsTypeLegacy {
			t.Fatalf("s3-credentials-type default = %q, want %q", stringFlag.Value, storage.S3CredentialsTypeLegacy)
		}
		return
	}

	t.Fatal("s3-credentials-type flag not found")
}

func TestS3PurgeNotice(t *testing.T) {
	testCases := []struct {
		days, interval int
		want           string
	}{
		{0, 0, ""},
		{0, 24, ""},
		{14, 0, "purge-days is 14 but purge-interval is not set: expired uploads are not deleted from the bucket"},
		{14, 24, "uploads older than 14 days are deleted from the bucket every 24 hours"},
		{213504, 24, "purge-days is larger than 106751: uploads are never deleted from the bucket"},
	}

	for _, testCase := range testCases {
		if got := s3PurgeNotice(testCase.days, testCase.interval); got != testCase.want {
			t.Errorf("s3PurgeNotice(%d, %d) = %q, want %q", testCase.days, testCase.interval, got, testCase.want)
		}
	}
}
