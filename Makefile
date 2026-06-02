# htap-core: row-store aggregation data generator + Arrow columnar

CC       ?= gcc
CXX      ?= g++
AR       ?= ar
CFLAGS   ?= -O3 -Wall -Wextra -fPIC -std=c11
CXXFLAGS ?= -O3 -Wall -Wextra -fPIC -std=c++20
CPPFLAGS += -Iinclude
LDFLAGS  += -pthread -lm

ARROW_CFLAGS := $(shell pkg-config --cflags arrow)
ARROW_LIBS   := $(shell pkg-config --libs arrow)

LIBNAME      = libhtap_generator
ARROW_LIB    = libhtap_arrow
C_SRCS       = src/htap_core.c src/genzipf.c src/cpu_mapping.c src/agg_generator.c \
               src/agg_hash.c
CXX_SRCS     = src/agg_arrow.cpp
C_OBJS       = $(C_SRCS:.c=.o)
CXX_OBJS     = $(CXX_SRCS:.cpp=.o)

.PHONY: all clean install examples check-arrow

all: check-arrow $(LIBNAME).a $(ARROW_LIB).a examples/agg_demo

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

examples/agg_demo: examples/agg_demo.c $(LIBNAME).a $(ARROW_LIB).a
	$(CC) $(CFLAGS) $(CPPFLAGS) -o $@ $< $(LIBNAME).a $(ARROW_LIB).a \
		$(ARROW_LIBS) $(LDFLAGS) -lstdc++

clean:
	rm -f $(C_OBJS) $(CXX_OBJS) $(LIBNAME).a $(LIBNAME).so \
	      $(ARROW_LIB).a $(ARROW_LIB).so examples/agg_demo

install: $(LIBNAME).a $(ARROW_LIB).a
	install -d $(DESTDIR)$(PREFIX)/lib $(DESTDIR)$(PREFIX)/include/htap
	install -m 644 $(LIBNAME).a $(ARROW_LIB).a $(DESTDIR)$(PREFIX)/lib/
	install -m 644 include/*.h $(DESTDIR)$(PREFIX)/include/htap/

PREFIX ?= /usr/local
