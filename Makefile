# htap-core: row-store aggregation data generator + Arrow columnar

CC       ?= gcc
CXX      ?= g++
AR       ?= ar
CFLAGS   ?= -O3 -Wall -Wextra -fPIC -std=c11
CXXFLAGS ?= -O3 -Wall -Wextra -fPIC -std=c++20
CPPFLAGS += -Iinclude -Ibench -Itests
LDFLAGS  += -pthread -lm

ARROW_CFLAGS := $(shell pkg-config --cflags arrow 2>/dev/null)
ARROW_LIBS   := $(shell pkg-config --libs arrow 2>/dev/null)

LIBNAME      = libhtap_generator
ARROW_LIB    = libhtap_arrow
C_SRCS       = src/htap_core.c src/genzipf.c src/cpu_mapping.c src/row_gen.c \
               src/generator.c src/txn.c src/txn_workload.c \
               src/col_store.c src/col_delta.c
CXX_SRCS     = src/htap_arrow.cpp
C_OBJS       = $(C_SRCS:.c=.o)
CXX_OBJS     = $(CXX_SRCS:.cpp=.o)

BENCH_LIB_SRCS = bench/bench_timer.c bench/htap_bench.c
BENCH_LIB_OBJS = $(BENCH_LIB_SRCS:.c=.o)

TEST_HELPERS = tests/txn_test_helpers.o
TESTS        = tests/txn_snapshot_test tests/txn_col_overlay_test \
               tests/txn_snapshot_col_test tests/txn_concurrent_test
BENCH_BINS   = bench/gen_perf bench/txn_perf bench/ap_perf bench/init_perf bench/frontier \
               bench/arrow_perf

.PHONY: all clean install test bench bench-smoke bench-init \
        bench-frontier bench-arrow arrow check-arrow \
        bench-curve bench-curve-status bench-peak-ap bench-grid \
        bench-limits bench-setup-time

all: $(LIBNAME).a

arrow: check-arrow $(ARROW_LIB).a

test: $(LIBNAME).a $(TESTS)
	@for t in $(TESTS); do echo "=== $$t ===" && ./$$t || exit 1; done

bench: $(LIBNAME).a $(BENCH_LIB_OBJS) bench/gen_perf bench/txn_perf bench/ap_perf

bench-arrow: check-arrow $(LIBNAME).a $(ARROW_LIB).a bench/arrow_perf
	./bench/arrow_perf

bench-smoke: $(LIBNAME).a $(BENCH_LIB_OBJS) bench/init_perf bench/frontier
	./bench/init_perf --smoke
	./bench/frontier --smoke --csv bench/frontier_smoke.csv

bench-init: bench/init_perf
	./bench/init_perf

bench-setup-time: bench/init_perf
	./bench/init_perf --tuples $(or $(HTAP_TUPLES),20000000)

bench-frontier: bench/frontier
	./bench/frontier --smoke --csv bench/frontier_smoke.csv

bench-curve: bench/frontier
	./scripts/run_htap_curve.sh auto

bench-curve-status:
	./scripts/run_htap_curve.sh status

bench-peak-tp bench-peak-ap bench-limits: bench/frontier
	./scripts/run_htap_curve.sh limits

bench-grid: bench/frontier
	./scripts/run_htap_curve.sh grid

check-arrow:
	@pkg-config --exists arrow || \
	  (echo "ERROR: Apache Arrow not found (pkg-config arrow)."; exit 1)

$(LIBNAME).a: $(C_OBJS)
	$(AR) rcs $@ $(C_OBJS)

$(ARROW_LIB).a: $(CXX_OBJS)
	$(AR) rcs $@ $(CXX_OBJS)

$(LIBNAME).so: $(C_OBJS)
	$(CC) -shared -o $@ $(C_OBJS) $(LDFLAGS)

$(ARROW_LIB).so: $(CXX_OBJS) $(LIBNAME).a
	$(CXX) -shared -o $@ $(CXX_OBJS) $(LIBNAME).a $(ARROW_LIBS) $(LDFLAGS)

src/%.o: src/%.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -c -o $@ $<

src/%.o: src/%.cpp
	$(CXX) $(CXXFLAGS) $(CPPFLAGS) $(ARROW_CFLAGS) -c -o $@ $<

bench/%.o: bench/%.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -c -o $@ $<

tests/txn_test_helpers.o: tests/txn_test_helpers.c tests/txn_test_helpers.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c -o $@ tests/txn_test_helpers.c

tests/%: tests/%.c $(TEST_HELPERS) $(LIBNAME).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ $< $(TEST_HELPERS) $(LIBNAME).a \
		$(LDFLAGS)

bench/gen_perf: bench/gen_perf.c bench/bench_timer.o $(LIBNAME).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ bench/gen_perf.c bench/bench_timer.o \
		$(LIBNAME).a $(LDFLAGS)

bench/txn_perf: bench/txn_perf.c bench/bench_timer.o $(LIBNAME).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ bench/txn_perf.c bench/bench_timer.o \
		$(LIBNAME).a $(LDFLAGS)

bench/ap_perf: bench/ap_perf.c $(BENCH_LIB_OBJS) $(LIBNAME).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ bench/ap_perf.c $(BENCH_LIB_OBJS) \
		$(LIBNAME).a $(LDFLAGS)

bench/init_perf: bench/init_perf.c bench/bench_timer.o $(LIBNAME).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ bench/init_perf.c bench/bench_timer.o \
		$(LIBNAME).a $(LDFLAGS)

bench/frontier: bench/frontier.c $(BENCH_LIB_OBJS) $(LIBNAME).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ bench/frontier.c $(BENCH_LIB_OBJS) \
		$(LIBNAME).a $(LDFLAGS)

bench/arrow_perf: bench/arrow_perf.c bench/bench_timer.o $(LIBNAME).a $(ARROW_LIB).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ bench/arrow_perf.c bench/bench_timer.o \
		$(LIBNAME).a $(ARROW_LIB).a $(ARROW_LIBS) $(LDFLAGS) -lstdc++

clean:
	rm -f $(C_OBJS) $(CXX_OBJS) $(BENCH_LIB_OBJS) $(LIBNAME).a $(LIBNAME).so \
	      $(ARROW_LIB).a $(ARROW_LIB).so $(TESTS) $(TEST_HELPERS) \
	      $(BENCH_BINS) bench/frontier_smoke.csv

install: $(LIBNAME).a
	install -d $(DESTDIR)$(PREFIX)/lib $(DESTDIR)$(PREFIX)/include/htap
	install -m 644 $(LIBNAME).a $(DESTDIR)$(PREFIX)/lib/
	install -m 644 include/*.h $(DESTDIR)$(PREFIX)/include/htap/

PREFIX ?= /usr/local
