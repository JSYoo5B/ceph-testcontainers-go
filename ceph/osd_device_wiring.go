package ceph

import (
	"context"
	"errors"
)

// seal spends the creation one-shot without creating anything, so that no
// holder of this recipe can start it any more. startOSD then reports the
// ordinary "do not replay" error. Sealing a recipe that was already started
// changes nothing; the release rules of osdDeviceClaims cover a claim whose
// creation was attempted.
func (r *osdLaunchRecipe) seal() { r.started.CompareAndSwap(false, true) }

// registerBlockDeviceOSD registers the next OSD, builds its launch recipe, maps
// the caller-verified device into that recipe and claims the device under the
// caller's lease token. It hands the launch back for startOSD. The caller holds
// Container.mu and keeps it through startOSD; osd_device_launch.go describes the
// lease and the locks.
//
// The order is fixed: check the inputs, registerOSD, attachBlockDevice, claim.
// The claim comes last, so the table never holds one for a recipe without a
// device. The token is opaque and passes through unchanged.
//
// An invalid device or token fails before registerOSD: no OSD is registered and
// the zero launch is returned. A failure of registerOSD is returned as it is. A
// failure of the attach or of the claim leaves the OSD registered for Terminate
// and no new claim; the recipe is sealed, because its creation was never
// attempted, and the returned launch carries the OSD and that recipe. On
// success the claim is held with its creation not attempted, and from then on
// follows the rules of osdDeviceClaims. The caller must not drop it any other
// way.
func (f osdFleet) registerBlockDeviceOSD(ctx context.Context, config OSDConfig, image string, device osdBlockDevice, lease string) (osdLaunch, error) {
	if err := device.validate(); err != nil {
		return osdLaunch{}, err
	}
	if !osdDeviceLease.MatchString(lease) {
		return osdLaunch{}, errors.New("OSD device launch needs a lease token of letters, digits and . _ : -")
	}
	launch, err := f.registerOSD(ctx, config, image, nil)
	if err != nil {
		return launch, err
	}
	if err := launch.recipe.attachBlockDevice(device); err != nil {
		launch.recipe.seal()
		return launch, err
	}
	if err := f.deviceClaims.claim(launch.osd.ID, lease, device, &launch.recipe.started); err != nil {
		launch.recipe.seal()
		return launch, err
	}
	return launch, nil
}
