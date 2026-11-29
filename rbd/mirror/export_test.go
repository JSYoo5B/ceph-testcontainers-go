package mirror

import "testing"

// EnableImageReachesNative reports whether EnableImage admits name: an
// admitted name reaches the source image read of a link with no policy
// identities, a refused one sends no command.
func EnableImageReachesNative(t *testing.T, name string) bool {
	client := &rbdEnableFixture{info: rbdImageStatusInfo("original", "snapshot", "global", true)}
	link := &Container{pair: rbdMirrorPair{sourceClient: client, config: Config{Pool: "images", Mode: ModeSnapshot}}}
	_ = link.EnableImage(t.Context(), name)
	return len(client.calls) != 0
}

// ImageStatusReachesNative reports whether ImageStatus admits name: an
// admitted name reaches the source image read, a refused one reads no image.
func ImageStatusReachesNative(t *testing.T, name string) bool {
	link, source, _, _ := newRBDImageStatusFixture(t, ModeSnapshot, "", "")
	_, _ = link.ImageStatus(t.Context(), name)
	return len(source.imageCalls) != 0
}
