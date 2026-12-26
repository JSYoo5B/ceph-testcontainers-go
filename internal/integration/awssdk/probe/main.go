// This independent consumer fixture plays the system under test with the AWS
// SDK for Go. The parent testcontainers module imports no S3 SDK; an
// integration test builds this module and runs the binary with the
// credentials it hands off.
//
// By default each run is one fresh client process: it reads the endpoint, region and
// object from flags and the key pair from AWS_ACCESS_KEY_ID and
// AWS_SECRET_ACCESS_KEY, so no key appears on a command line. It performs one
// operation (create-bucket, put or get) and prints one JSON line: whether RGW
// accepted the credentials, the SHA-256 of the object it read or wrote, and
// the version of the S3 SDK module it was built with. In key-pair mode it exits
// nonzero when the operation failed for another reason than refused credentials or an
// untrusted certificate. With the temporary credentials of -role-arn, only
// AccessDenied counts as refused, so an invalid temporary key or signature
// also exits nonzero. Its messages never include the keys.
//
// With -ca-file, an https endpoint is trusted only through the PEM
// certificates in that file, as an application configured with a private CA
// trusts it: the system roots are not used, and certificate and host name
// verification stay enabled. A certificate that the file does not verify is
// reported as the outcome untrusted, apart from a refusal by RGW.
//
// With -role-arn, the probe is an STS consumer: it first calls AssumeRole for
// that role with the key pair and reports whether STS issued temporary
// credentials and the assumed-role ARN; when it did, it performs the
// operation with the temporary credentials and their session token, which it
// never prints.
//
// With TC_WEB_TOKEN and -role-arn, AssumeRoleWithWebIdentity replaces
// AssumeRole and requires no AWS key pair. A decoded STS API error with an
// HTTP response (including 5xx) exits zero and reports status and code.
// Check these fields before interpreting the S3 outcome. Transport errors,
// missing credentials and response encoding failures exit nonzero.
//
// With -hold, the probe performs a GET for each line it reads from its
// standard input, with the same client and session, and prints one JSON line
// for each. TC_WEB_TOKEN makes each line the object key. Otherwise the
// probe reads the fixed -object. The reported operation is get.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type result struct {
	// Status reports HTTP failures for WebIdentity and refused S3 requests.
	Status int `json:"status,omitempty"`
	// Code identifies the STS API error for a failed web exchange.
	Code      string `json:"code,omitempty"`
	Operation string `json:"operation"`
	// Role, with -role-arn, is assumed when STS issued temporary credentials
	// for the role and refused when it refused the AssumeRole request;
	// AssumedARN is the assumed-role identity STS returned.
	Role       string `json:"role,omitempty"`
	AssumedARN string `json:"assumed_arn,omitempty"`
	// Outcome is accepted when RGW accepted the credentials, refused when it
	// refused them, and untrusted when the -ca-file certificates do not
	// verify the endpoint's certificate. It is empty when the role was
	// refused.
	Outcome string `json:"outcome,omitempty"`
	SHA256  string `json:"sha256,omitempty"`
	// SDK is the S3 SDK module and version that the probe was built with.
	SDK string `json:"sdk"`
}

// refusedCodes are the S3 error codes of a request whose credentials RGW
// does not accept.
var refusedCodes = map[string]bool{"InvalidAccessKeyId": true, "SignatureDoesNotMatch": true, "AccessDenied": true}

// assumeRefusedCodes are the STS error codes of an AssumeRole that RGW
// refuses: refused credentials, a principal the trust policy does not allow,
// or a role that does not exist.
var assumeRefusedCodes = map[string]bool{"InvalidAccessKeyId": true, "SignatureDoesNotMatch": true, "AccessDenied": true, "NoSuchEntity": true}

func main() {
	var endpoint, region, bucket, object, operation, data, roleARN, caFile string
	flag.StringVar(&endpoint, "endpoint", "", "S3 endpoint URL")
	flag.StringVar(&region, "region", "", "S3 region")
	flag.StringVar(&bucket, "bucket", "", "existing bucket")
	flag.StringVar(&object, "object", "", "object key")
	flag.StringVar(&operation, "operation", "", "create-bucket, get or put")
	flag.StringVar(&data, "data", "", "object content that put writes")
	flag.StringVar(&roleARN, "role-arn", "", "role to assume with STS before the operation")
	flag.StringVar(&caFile, "ca-file", "", "PEM certificates that alone verify an https endpoint")
	hold := flag.Bool("hold", false, "read one line per GET using the initial session")
	flag.Parse()
	web := os.Getenv("TC_WEB_TOKEN")
	access, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	if endpoint == "" || region == "" || bucket == "" || (object == "" && operation != "create-bucket") || (web != "" && roleARN == "") || (web == "" && (access == "" || secret == "")) || (operation != "get" && operation != "put" && operation != "create-bucket") {
		fmt.Fprintln(os.Stderr, "s3 probe: -endpoint, -region, -bucket, -object, -operation create-bucket|get|put and either an AWS key pair or TC_WEB_TOKEN with -role-arn are required")
		os.Exit(2)
	}
	transport, err := newHTTPClient(caFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "s3 probe: %v\n", err)
		os.Exit(2)
	}
	limit := time.Minute
	if web != "" {
		limit = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	out := result{Operation: operation, SDK: sdkVersion()}
	token := ""
	if web != "" {
		session, err := sts.New(sts.Options{BaseEndpoint: aws.String(endpoint), Region: region, RetryMaxAttempts: 1, HTTPClient: transport}).AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityInput{RoleArn: &roleARN, RoleSessionName: aws.String("service"), WebIdentityToken: &web})
		if err != nil {
			var response *smithyhttp.ResponseError
			var api smithy.APIError
			// The SDK may wrap a failed connection in a response with status zero.
			if !errors.As(err, &response) || response.HTTPStatusCode() == 0 || !errors.As(err, &api) {
				switch {
				case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
					fmt.Fprintln(os.Stderr, "s3 probe: AssumeRoleWithWebIdentity timed out")
				case response == nil || response.HTTPStatusCode() == 0:
					fmt.Fprintln(os.Stderr, "s3 probe: AssumeRoleWithWebIdentity failed without an HTTP response")
				default:
					fmt.Fprintf(os.Stderr, "s3 probe: AssumeRoleWithWebIdentity could not decode HTTP %d\n", response.HTTPStatusCode())
				}
				os.Exit(1)
			}
			out.Status, out.Code = response.HTTPStatusCode(), api.ErrorCode()
			if json.NewEncoder(os.Stdout).Encode(out) != nil {
				fmt.Fprintln(os.Stderr, "s3 probe: could not write WebIdentity error result")
				os.Exit(1)
			}
			return
		}
		c := session.Credentials
		if c == nil {
			fmt.Fprintln(os.Stderr, "s3 probe: AssumeRoleWithWebIdentity returned no credentials")
			os.Exit(1)
		}
		access, secret, token = aws.ToString(c.AccessKeyId), aws.ToString(c.SecretAccessKey), aws.ToString(c.SessionToken)
		if access == "" || secret == "" || token == "" {
			fmt.Fprintln(os.Stderr, "s3 probe: AssumeRoleWithWebIdentity returned incomplete credentials")
			os.Exit(1)
		}
		out.Role = "assumed"
	} else if roleARN != "" {
		assumed, err := sts.New(sts.Options{
			BaseEndpoint:     aws.String(endpoint),
			Region:           region,
			Credentials:      credentials.NewStaticCredentialsProvider(access, secret, ""),
			RetryMaxAttempts: 1,
			HTTPClient:       transport,
		}).AssumeRole(ctx, &sts.AssumeRoleInput{RoleArn: aws.String(roleARN), RoleSessionName: aws.String("tc-probe"), DurationSeconds: aws.Int32(900)})
		var apiErr smithy.APIError
		switch {
		case err == nil && assumed.Credentials != nil && assumed.AssumedRoleUser != nil:
			out.Role, out.AssumedARN = "assumed", aws.ToString(assumed.AssumedRoleUser.Arn)
			access, secret, token = aws.ToString(assumed.Credentials.AccessKeyId), aws.ToString(assumed.Credentials.SecretAccessKey), aws.ToString(assumed.Credentials.SessionToken)
			if access == "" || secret == "" || token == "" {
				fmt.Fprintln(os.Stderr, "s3 probe: AssumeRole answered without temporary credentials")
				os.Exit(1)
			}
		case errors.As(err, &apiErr) && assumeRefusedCodes[apiErr.ErrorCode()]:
			out.Role = "refused"
			if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
				os.Exit(1)
			}
			return
		case untrusted(err):
			out.Outcome = "untrusted"
			if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
				os.Exit(1)
			}
			return
		default:
			code := "none"
			if errors.As(err, &apiErr) {
				code = apiErr.ErrorCode()
			}
			fmt.Fprintf(os.Stderr, "s3 probe: AssumeRole failed (STS error code %s)\n", code)
			os.Exit(1)
		}
	}
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       region,
		Credentials:  credentials.NewStaticCredentialsProvider(access, secret, token),
		UsePathStyle: true,
		HTTPClient:   transport,
		// One attempt: the caller polls, and a refused request is not retried.
		RetryMaxAttempts: 1,
		// Checksums only where S3 requires them, so the probe does not depend
		// on the gateway release's flexible checksum support.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	if *hold {
		out.Operation = "get"
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			key := object
			if web != "" {
				key = scanner.Text()
			}
			request(ctx, client, out, "get", bucket, key, data)
		}
		if scanner.Err() != nil {
			fmt.Fprintln(os.Stderr, "s3 probe: read held session input failed")
			os.Exit(1)
		}
		return
	}
	request(ctx, client, out, operation, bucket, object, data)
}

func request(ctx context.Context, client *s3.Client, out result, operation, bucket, object, data string) {
	out.Outcome = "accepted"
	var err error
	var content []byte
	switch operation {
	case "create-bucket":
		_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	case "get":
		var response *s3.GetObjectOutput
		response, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(object)})
		if err == nil {
			content, err = io.ReadAll(response.Body)
			_ = response.Body.Close()
		}
	case "put":
		content = []byte(data)
		_, err = client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(object), Body: bytes.NewReader(content)})
	}
	var apiErr smithy.APIError
	switch {
	case err == nil && operation == "create-bucket":
	case err == nil:
		sum := sha256.Sum256(content)
		out.SHA256 = hex.EncodeToString(sum[:])
	case errors.As(err, &apiErr) && refusedCodes[apiErr.ErrorCode()] && (out.Role != "assumed" || apiErr.ErrorCode() == "AccessDenied"):
		out.Outcome = "refused"
		var response *smithyhttp.ResponseError
		if errors.As(err, &response) {
			out.Status = response.HTTPStatusCode()
		}
	case untrusted(err):
		out.Outcome = "untrusted"
	default:
		code := "none"
		if errors.As(err, &apiErr) {
			code = apiErr.ErrorCode()
		}
		fmt.Fprintf(os.Stderr, "s3 probe: %s failed (S3 error code %s)\n", operation, code)
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, "s3 probe: could not write S3 result")
		os.Exit(1)
	}
}

// httpClient is the HTTP client option of the S3 and STS clients.
type httpClient interface {
	Do(*http.Request) (*http.Response, error)
}

// newHTTPClient returns the HTTP client of the SDK clients: nil, the SDK
// default, without caFile, otherwise a client that trusts only the
// certificates in caFile.
func newHTTPClient(caFile string) (httpClient, error) {
	if caFile == "" {
		return nil, nil
	}
	data, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read -ca-file: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("-ca-file holds no PEM certificate")
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}, nil
}

// untrusted reports a request that failed because the endpoint's certificate
// did not verify.
func untrusted(err error) bool {
	var verification *tls.CertificateVerificationError
	var authority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	return errors.As(err, &verification) || errors.As(err, &authority) || errors.As(err, &hostname)
}

// sdkVersion names the S3 SDK module and the version the binary was built
// with.
func sdkVersion() string {
	const module = "github.com/aws/aws-sdk-go-v2/service/s3"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dependency := range info.Deps {
			if dependency.Path == module {
				return module + "@" + dependency.Version
			}
		}
	}
	return module + "@unknown"
}
