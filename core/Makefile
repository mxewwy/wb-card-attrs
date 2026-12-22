# Run from the repository root with: make -f core/Makefile
CXX ?= g++
PROTOC ?= protoc
PLUGIN ?= grpc_cpp_plugin
PKG_CONFIG ?= pkg-config
BUILD ?= core/build
GEN := $(BUILD)/gen
PROTO := proto/core/v1/core.proto
CPPFLAGS += -I$(GEN) -Icore $(shell $(PKG_CONFIG) --cflags grpc++ protobuf)
CXXFLAGS ?= -O2 -g0
WARN := -std=c++20 -pthread -Wall -Wextra -Wpedantic -Werror
LIBS := $(shell $(PKG_CONFIG) --libs grpc++ protobuf) -lz -pthread
STUBS := $(GEN)/core/v1/core.pb.cc $(GEN)/core/v1/core.grpc.pb.cc
HEADERS := $(GEN)/core/v1/core.pb.h $(GEN)/core/v1/core.grpc.pb.h
OWN := core/main.cpp core/service.cpp core/snapshot.cpp
ENGINE_OBJS := $(BUILD)/service.o $(BUILD)/snapshot.o
OBJS := $(BUILD)/core.pb.o $(BUILD)/core.grpc.pb.o
.DEFAULT_GOAL := server
.PHONY: server unit lint
server: $(BUILD)/card-attrs-core
$(STUBS) $(HEADERS) &: $(PROTO)
	mkdir -p $(GEN)
	$(PROTOC) -Iproto --cpp_out=$(GEN) --grpc_out=$(GEN) --plugin=protoc-gen-grpc=$$(command -v $(PLUGIN)) $(PROTO)
$(BUILD)/%.o: $(GEN)/core/v1/%.cc $(HEADERS)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -pthread -c $< -o $@
$(BUILD)/service.o: core/service.cpp core/service.hpp core/store.hpp core/snapshot.hpp $(HEADERS)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(WARN) -c $< -o $@
$(BUILD)/snapshot.o: core/snapshot.cpp core/snapshot.hpp core/log.hpp $(HEADERS)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(WARN) -c $< -o $@
$(BUILD)/card-attrs-core: core/main.cpp core/service.hpp core/store.hpp core/snapshot.hpp core/log.hpp $(HEADERS) $(OBJS) $(ENGINE_OBJS)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(WARN) core/main.cpp $(ENGINE_OBJS) $(OBJS) $(LIBS) -o $@
$(BUILD)/rpc_tests: core/rpc_tests.cpp core/service.hpp core/store.hpp core/snapshot.hpp $(HEADERS) $(OBJS) $(ENGINE_OBJS)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(WARN) core/rpc_tests.cpp $(ENGINE_OBJS) $(OBJS) $(LIBS) -o $@
$(BUILD)/unit: core/tests.cpp core/store.hpp $(HEADERS) $(BUILD)/core.pb.o
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(WARN) core/tests.cpp $(BUILD)/core.pb.o $(LIBS) -o $@
unit: $(BUILD)/unit $(BUILD)/rpc_tests
	$(BUILD)/unit
	$(BUILD)/rpc_tests
lint: $(HEADERS)
	clang-tidy --quiet --checks='-*,bugprone-sizeof-expression,bugprone-integer-division,bugprone-misplaced-widening-cast' --warnings-as-errors='*' $(OWN) core/tests.cpp core/rpc_tests.cpp -- -std=c++20 $(CPPFLAGS)
