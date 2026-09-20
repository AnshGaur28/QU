cmake_minimum_required(VERSION 3.20)

project(QU VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(SQLite3 REQUIRED)
find_package(Threads REQUIRED)

add_executable(qu
    app/main.cpp
    src/queue/Queue.cpp
    src/persistence/TaskStore.cpp
    src/util/Uuid.cpp
)

target_include_directories(qu
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(qu
    PRIVATE
        SQLite3::SQLite3
        Threads::Threads
)

# Optional: cmake --build build --target format
find_program(CLANG_FORMAT_EXE NAMES clang-format)
if(CLANG_FORMAT_EXE)
    file(GLOB_RECURSE QU_FORMAT_SOURCES
        CONFIGURE_DEPENDS
        "${CMAKE_CURRENT_SOURCE_DIR}/app/*.[ch]pp"
        "${CMAKE_CURRENT_SOURCE_DIR}/app/*.h"
        "${CMAKE_CURRENT_SOURCE_DIR}/include/*.[ch]pp"
        "${CMAKE_CURRENT_SOURCE_DIR}/include/*.h"
        "${CMAKE_CURRENT_SOURCE_DIR}/src/*.[ch]pp"
        "${CMAKE_CURRENT_SOURCE_DIR}/src/*.h"
    )
    add_custom_target(format
        COMMAND ${CLANG_FORMAT_EXE} -i ${QU_FORMAT_SOURCES}
        COMMENT "Running clang-format"
        VERBATIM
    )
endif()
