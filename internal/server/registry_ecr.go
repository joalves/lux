package server

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/processcreds"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	ststypes "github.com/aws/aws-sdk-go-v2/service/sts/types"
	"github.com/aws/smithy-go"
)

const (
	// ecrOwnerTag is the session tag the pull role's policy scopes
	// repositories by (repository/${aws:PrincipalTag/lux-owner}/*).
	ecrOwnerTag      = "lux-owner"
	ecrSessionPrefix = "luxd-registry-"
	ecrSession       = time.Hour
	// ecrMaxOwner: STS session names are at most 64 characters, and the
	// session is named ecrSessionPrefix + owner.
	ecrMaxOwner = 64 - len(ecrSessionPrefix)
)

var (
	// ecrHostRe: a private ECR registry, <account>.dkr.ecr.<region>.amazonaws.com
	// (.com.cn in China); its region is the first capture.
	ecrHostRe = regexp.MustCompile(`^[0-9]{12}\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com(\.cn)?$`)
	ecrRoleRe = regexp.MustCompile(`^arn:aws(-cn|-us-gov)?:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]{1,512}$`)
)

// ECRConfig is [registry.ecr].
type ECRConfig struct {
	Region      string
	PullRoleARN string
}

// Problems is what makes c unusable for the registry host and owners, each
// naming its TOML key and variable.
func (c ECRConfig) Problems(host string, owners []string) []string {
	problems := c.HostProblems(host)
	if !ecrRoleRe.MatchString(c.PullRoleARN) {
		problems = append(problems, fmt.Sprintf("registry.ecr.pull_role_arn (LUX_REGISTRY_ECR_PULL_ROLE_ARN) %q: want arn:<partition>:iam::<account>:role/<name>", c.PullRoleARN))
	}
	for i, owner := range owners {
		if len(owner) > ecrMaxOwner {
			problems = append(problems, fmt.Sprintf("registry.grants[%d].owner %q: provider ecr allows at most %d characters", i, owner, ecrMaxOwner))
		}
	}
	return problems
}

// HostProblems is Problems for the host and region only: all that
// registry integrations need when there are no pull grants.
func (c ECRConfig) HostProblems(host string) []string {
	var problems []string
	m := ecrHostRe.FindStringSubmatch(host)
	if m == nil {
		problems = append(problems, fmt.Sprintf("registry.host (LUX_REGISTRY_HOST) %q: provider ecr wants <account>.dkr.ecr.<region>.amazonaws.com", host))
	}
	switch {
	case c.Region == "":
		problems = append(problems, "registry.ecr.region (LUX_REGISTRY_ECR_REGION) is required")
	case m != nil && m[1] != c.Region:
		problems = append(problems, fmt.Sprintf("registry.ecr.region (LUX_REGISTRY_ECR_REGION) %q: registry.host is in %s", c.Region, m[1]))
	}
	return problems
}

// ECRPartition is the AWS partition of a private ECR registry host (aws,
// aws-cn or aws-us-gov); "" when host is not one.
func ECRPartition(host string) string {
	m := ecrHostRe.FindStringSubmatch(host)
	switch {
	case m == nil:
		return ""
	case m[2] != "":
		return "aws-cn"
	case strings.HasPrefix(m[1], "us-gov-"):
		return "aws-us-gov"
	}
	return "aws"
}

// ECRSource mints ECR pull tokens: STS AssumeRole of the pull role with
// luxd's own credentials and the session tag lux-owner=<owner>, then ECR
// GetAuthorizationToken with the assumed ones. The pull role's policy
// limits the token to repository/<owner>/* (docs/operations.md).
type ECRSource struct {
	roleARN string
	api     ecrAPI
}

// NewECRSource is an ECRSource on the AWS SDK and luxd's default
// credential chain, loaded on first use.
func NewECRSource(c ECRConfig) *ECRSource {
	return &ECRSource{roleARN: c.PullRoleARN, api: &awsECR{region: c.Region}}
}

// ecrAPI is the two AWS calls a mint takes.
type ecrAPI interface {
	AssumeRole(ctx context.Context, in *sts.AssumeRoleInput) (*ststypes.Credentials, error)
	AuthorizationToken(ctx context.Context, creds *ststypes.Credentials) (*ecrtypes.AuthorizationData, error)
}

func (s *ECRSource) Mint(ctx context.Context, owner string) (RegistryToken, error) {
	tok, session, err := mintECR(ctx, s.api, &sts.AssumeRoleInput{
		RoleArn:         aws.String(s.roleARN),
		RoleSessionName: aws.String(ecrSessionPrefix + owner),
		DurationSeconds: aws.Int32(int32(ecrSession / time.Second)),
		Tags:            []ststypes.Tag{{Key: aws.String(ecrOwnerTag), Value: aws.String(owner)}},
	})
	// A token is presumed to last no longer than the session that minted it.
	if err == nil && session != nil && session.Before(tok.Expires) {
		tok.Expires = *session
	}
	return tok, err
}

// mintECR assumes in's role and asks ECR for a token with its session.
// The token's Expires is ECR's own; session is when the session ends.
func mintECR(ctx context.Context, api ecrAPI, in *sts.AssumeRoleInput) (tok RegistryToken, session *time.Time, err error) {
	creds, err := api.AssumeRole(ctx, in)
	if err != nil {
		return RegistryToken{}, nil, ecrCallError("sts:AssumeRole", err)
	}
	if creds == nil {
		return RegistryToken{}, nil, errors.New("sts:AssumeRole: no credentials")
	}
	d, err := api.AuthorizationToken(ctx, creds)
	if err != nil {
		return RegistryToken{}, nil, ecrCallError("ecr:GetAuthorizationToken", err)
	}
	if d == nil || d.AuthorizationToken == nil || d.ExpiresAt == nil {
		return RegistryToken{}, nil, errors.New("ecr:GetAuthorizationToken: no token")
	}
	// The errors below never quote the token: it may be a valid one.
	raw, err := base64.StdEncoding.DecodeString(*d.AuthorizationToken)
	if err != nil {
		return RegistryToken{}, nil, errors.New("ecr:GetAuthorizationToken: token is not base64")
	}
	user, pass, ok := strings.Cut(string(raw), ":")
	if !ok || user != "AWS" || pass == "" {
		return RegistryToken{}, nil, errors.New("ecr:GetAuthorizationToken: token is not AWS:password")
	}
	return RegistryToken{User: user, Password: pass, Expires: *d.ExpiresAt}, creds.Expiration, nil
}

// ecrCallError is call's err. The SDK's errors for an answer, or the output
// of a credential_process, that it could not read quote it, credentials and
// all, so those are not wrapped.
func ecrCallError(call string, err error) error {
	if de := (*smithy.DeserializationError)(nil); errors.As(err, &de) {
		return errors.New(call + ": the answer could not be read")
	}
	if pe := (*processcreds.ProviderError)(nil); errors.As(err, &pe) {
		return errors.New(call + ": luxd's credential_process failed")
	}
	return fmt.Errorf("%s: %w", call, err)
}

const (
	ecrRunSessionPrefix = "luxd-run-"
	// ecrRunSession is STS's shortest: the session only fetches the token,
	// which stays valid for ECR's own expiry after it.
	ecrRunSession = 15 * time.Minute
)

// ECRAccessSource sends no session tags: the container role's trust policy
// allows only sts:AssumeRole.
type ECRAccessSource struct {
	api ecrAPI
}

// NewECRAccessSource uses luxd's default credential chain, loaded on first use.
func NewECRAccessSource(region string) *ECRAccessSource {
	return &ECRAccessSource{api: &awsECR{region: region}}
}

func (s *ECRAccessSource) MintAccess(ctx context.Context, runID, roleARN string, policy []byte) (RegistryToken, error) {
	tok, _, err := mintECR(ctx, s.api, &sts.AssumeRoleInput{
		RoleArn:         aws.String(roleARN),
		RoleSessionName: aws.String(truncate(ecrRunSessionPrefix+runID, 64)),
		DurationSeconds: aws.Int32(int32(ecrRunSession / time.Second)),
		Policy:          aws.String(string(policy)),
	})
	return tok, err
}

type awsECR struct {
	region string
	once   sync.Once
	cfg    aws.Config
	err    error
}

func (r *awsECR) load(ctx context.Context) (aws.Config, error) {
	r.once.Do(func() { r.cfg, r.err = config.LoadDefaultConfig(ctx, config.WithRegion(r.region)) })
	return r.cfg, r.err
}

func (r *awsECR) AssumeRole(ctx context.Context, in *sts.AssumeRoleInput) (*ststypes.Credentials, error) {
	cfg, err := r.load(ctx)
	if err != nil {
		return nil, err
	}
	out, err := sts.NewFromConfig(cfg).AssumeRole(ctx, in)
	if err != nil {
		return nil, err
	}
	return out.Credentials, nil
}

func (r *awsECR) AuthorizationToken(ctx context.Context, c *ststypes.Credentials) (*ecrtypes.AuthorizationData, error) {
	cfg, err := r.load(ctx)
	if err != nil {
		return nil, err
	}
	out, err := ecr.NewFromConfig(cfg, func(o *ecr.Options) {
		o.Credentials = credentials.NewStaticCredentialsProvider(aws.ToString(c.AccessKeyId), aws.ToString(c.SecretAccessKey), aws.ToString(c.SessionToken))
	}).GetAuthorizationToken(ctx, &ecr.GetAuthorizationTokenInput{})
	if err != nil {
		return nil, err
	}
	if len(out.AuthorizationData) == 0 {
		return nil, errors.New("no authorization data")
	}
	return &out.AuthorizationData[0], nil
}
