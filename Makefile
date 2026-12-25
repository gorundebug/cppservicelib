.PHONY: test

# Tests run in Docker. Select one target and its tests with:
#   make test TARGET=servicelib_store_test TESTS=store_test
TARGET ?=
TESTS ?=

test:
	CMAKE_BUILD_TARGET="$(TARGET)" CTEST_REGEX="$(TESTS)" ./scripts/test.sh
