package rgw_test

import (
	"strings"
	"testing"
)

const s3ResultPrefix = `<?xml version="1.0" encoding="UTF-8"?>`
const s3ResultNamespace = ` xmlns="http://s3.amazonaws.com/doc/2006-03-01/"`

func TestRGWS3VersionListing(t *testing.T) {
	const start = s3ResultPrefix + "<ListVersionsResult" + s3ResultNamespace + ">" +
		"<Name>tc-s3-versions</Name><IsTruncated>false</IsTruncated>"
	const first = "<Version><Key>versioned</Key><VersionId>one</VersionId><IsLatest>false</IsLatest></Version>"
	const second = "<Version><Key>versioned</Key><VersionId>two</VersionId><IsLatest>false</IsLatest></Version>"
	const marker = "<DeleteMarker><Key>versioned</Key><VersionId>gone</VersionId><IsLatest>true</IsLatest></DeleteMarker>"
	const end = "</ListVersionsResult>"
	const valid = start + marker + second + first + end

	for _, test := range []struct {
		name, body string
		valid      bool
	}{
		{"latest first", valid, true},
		{"reordered", start + first + second + marker + end, true},
		{"wrong root", strings.ReplaceAll(valid, "ListVersionsResult", "ListBucketResult"), false},
		{"wrong bucket", strings.Replace(valid, "tc-s3-versions", "/tc-s3-versions", 1), false},
		{"truncated", strings.Replace(valid, "false", "true", 1), false},
		{"missing truncation", strings.Replace(valid, "<IsTruncated>false</IsTruncated>", "", 1), false},
		{"substituted version", strings.Replace(valid, ">two<", ">other<", 1), false},
		{"duplicate version", start + first + first + marker + end, false},
		{"wrong marker", strings.Replace(valid, ">gone<", ">one<", 1), false},
		{"swapped kinds", strings.NewReplacer(">one<", ">gone<", ">gone<", ">one<").Replace(valid), false},
		{"extra marker", start + first + second + marker + marker + end, false},
		{"missing version", start + marker + second + end, false},
		{"wrong marker key", strings.Replace(valid, "versioned", "other", 1), false},
		{"wrong version key", start + strings.Replace(first, "versioned", "other", 1) + second + marker + end, false},
		{"missing latest", strings.Replace(valid, "<IsLatest>false</IsLatest>", "", 1), false},
		{"swapped latest", start + strings.Replace(first, "false", "true", 1) + second + strings.Replace(marker, "true", "false", 1) + end, false},
		{"two latest", start + strings.Replace(first, "false", "true", 1) + second + marker + end, false},
		{"no latest", start + first + second + strings.Replace(marker, "true", "false", 1) + end, false},
		{"second root", valid + "<Error/>", false},
		{"truncated unrelated rows", "<ListVersionsResult><IsTruncated>true</IsTruncated><Version><VersionId>other</VersionId></Version><Version><VersionId>other</VersionId></Version><DeleteMarker><VersionId>other</VersionId></DeleteMarker></ListVersionsResult>", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := checkS3VersionListing([]byte(test.body), "tc-s3-versions", "versioned", "one", "two", "gone")
			if (err == nil) != test.valid {
				t.Fatalf("want valid=%v, got error %v", test.valid, err)
			}
		})
	}

	for _, ids := range [][3]string{{"one", "two", "one"}, {"one", "two", "two"}, {"one", "one", "gone"}, {"one", "two", ""}} {
		body := strings.NewReplacer(">two<", ">"+ids[1]+"<", ">gone<", ">"+ids[2]+"<").Replace(valid)
		if checkS3VersionListing([]byte(body), "tc-s3-versions", "versioned", ids[0], ids[1], ids[2]) == nil {
			t.Errorf("accepted invalid saved IDs %q with matching rows", ids)
		}
	}
}

func TestRGWS3MultipartCompletion(t *testing.T) {
	const start = "<CompleteMultipartUploadResult" + s3ResultNamespace + ">"
	const object = "<Bucket>tc-s3-protocol</Bucket><Key>multipart</Key>"
	const end = "</CompleteMultipartUploadResult>"
	const valid = s3ResultPrefix + start + object + "<ETag>etag</ETag>" + end
	for _, test := range []struct {
		name, body string
		valid      bool
	}{
		{"completed", valid + "\n", true},
		{"plain", "<CompleteMultipartUploadResult>" + object + end, true},
		{"embedded error", start + object + "<Error/>" + end, false},
		{"unclosed", "<CompleteMultipartUploadResult>", false},
		{"missing end", start + object, false},
		{"HTTP 200 Error", "<Error><Code>AccessDenied</Code></Error>", false},
		{"HTTP 200 namespaced Error", `<Error xmlns="urn:x"><Message><![CDATA[<CompleteMultipartUploadResult>]]></Message></Error>`, false},
		{"wrong bucket", strings.Replace(valid, "tc-s3-protocol", "other", 1), false},
		{"wrong key", strings.Replace(valid, "multipart", "other", 1), false},
		{"nested fields", start + "<Other>" + object + "</Other>" + end, false},
		{"empty result", start + end, false},
		{"second root", valid + "<Other/>", false},
		{"trailing text", valid + "unexpected", false},
		{"malformed suffix", valid + "<", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := checkS3MultipartCompletion([]byte(test.body), "tc-s3-protocol", "multipart")
			if (err == nil) != test.valid {
				t.Fatalf("want valid=%v, got error %v", test.valid, err)
			}
		})
	}
}

func TestRGWS3EmptyUploadListing(t *testing.T) {
	const start = s3ResultPrefix + "<ListMultipartUploadsResult" + s3ResultNamespace + ">"
	const bucket = "<Bucket>tc-s3-protocol</Bucket>"
	const complete = "<IsTruncated>false</IsTruncated>"
	const end = "</ListMultipartUploadsResult>"
	const valid = start + bucket + complete + end
	for _, test := range []struct {
		name, body string
		valid      bool
	}{
		{"empty", valid, true},
		{"pending", start + bucket + complete + "<Upload/>" + end, false},
		{"wrong bucket", start + "<Bucket>other</Bucket>" + complete + end, false},
		{"missing bucket", start + complete + end, false},
		{"truncated", start + bucket + "<IsTruncated>true</IsTruncated>" + end, false},
		{"conflicting truncation", start + bucket + "<IsTruncated>true</IsTruncated>" + complete + end, false},
		{"missing truncation", start + bucket + end, false},
		{"empty truncation", start + bucket + "<IsTruncated/>" + end, false},
		{"Error", "<Error><Code>AccessDenied</Code></Error>", false},
		{"second root", valid + "<Error/>", false},
		{"empty result and Error", "<ListMultipartUploadsResult/><Error/>", false},
		{"unfinished", start + bucket + complete, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := checkS3EmptyUploadListing([]byte(test.body), "tc-s3-protocol")
			if (err == nil) != test.valid {
				t.Fatalf("want valid=%v, got error %v", test.valid, err)
			}
		})
	}
}
