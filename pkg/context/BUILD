load("//tools:defs.bzl", "go_library", "go_test")

package(
    default_applicable_licenses = ["//:license"],
    licenses = ["notice"],
)

go_library(
    name = "context",
    srcs = [
        "context.go",
    ],
    visibility = ["//:sandbox"],
    deps = [
        "//pkg/log",
        "//pkg/waiter",
    ],
)

go_test(
    name = "context_test",
    size = "small",
    srcs = ["context_test.go"],
    embed = [":context"],
)
