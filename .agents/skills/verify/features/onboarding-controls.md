# Onboarding and controls

Account registration does not establish a successful login.

For offline coverage, run `python3 -m unittest tests.test_onboarding
tests.test_control_ui tests.test_controls tests.test_group_setup tests.test_setup_flow`.

The live group setup checks are in `README.md`. Confirm that replies stay in
the selected topic and no worker starts for menu input.
