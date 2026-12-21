cmake_minimum_required(VERSION 3.10)
project(pgton)

list(APPEND CMAKE_MODULE_PATH ${CMAKE_CURRENT_LIST_DIR}/../cmake)

find_package(PostgreSQL REQUIRED)
add_postgresql_extension(pgton
  VERSION 1.0
  SOURCES pgton.c
  SCRIPTS pgton--1.0.sql
  REGRESS basic)
set_target_properties(pgton PROPERTIES OUTPUT_NAME pgton-1.0)

enable_testing()
