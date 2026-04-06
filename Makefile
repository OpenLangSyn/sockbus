CXX     = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -Werror -O2 -fPIC
LIBS    = -lpthread
INCLUDE = -Iinclude

SRC     = src/sockbus.cpp
LIB     = build/libsockbus.a
SO      = build/libsockbus.so
TEST    = build/unit_test

PREFIX  = /usr/local

.PHONY: all clean test install uninstall

all: $(LIB) $(SO)

build:
	mkdir -p build

build/sockbus.o: src/sockbus.cpp include/sockbus.hpp | build
	$(CXX) $(CXXFLAGS) $(INCLUDE) -c $< -o $@

$(LIB): build/sockbus.o
	ar rcs $@ $^

$(SO): build/sockbus.o
	$(CXX) -shared -o $@ $^ $(LIBS)

$(TEST): tests/unit_test.cpp $(LIB) | build
	$(CXX) $(CXXFLAGS) $(INCLUDE) $< -o $@ -Lbuild -lsockbus $(LIBS) -Wl,-rpath,build

test: $(TEST)
	./$(TEST)

install: $(LIB) $(SO) include/sockbus.hpp
	install -d $(PREFIX)/lib $(PREFIX)/include
	install -m 644 $(LIB) $(PREFIX)/lib/
	install -m 755 $(SO) $(PREFIX)/lib/
	install -m 644 include/sockbus.hpp $(PREFIX)/include/
	ldconfig

uninstall:
	rm -f $(PREFIX)/lib/libsockbus.a $(PREFIX)/lib/libsockbus.so
	rm -f $(PREFIX)/include/sockbus.hpp
	ldconfig

clean:
	rm -rf build
