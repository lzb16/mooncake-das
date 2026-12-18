# L4 decoupling tests (mooncake-store/tests/l4). Kept separate from the
# mainline test files so the mainline suites do not grow L4-specific cases.
# add_store_test() is inherited from the parent tests/CMakeLists.txt.

add_store_test(l4_bucket_put_test l4_bucket_put_test.cpp)
