# Let Go's build cache track imported/internal sources on every invocation.
# The strict reader and shared models are pure Go.
add_custom_target(ton-webhooks ALL
  COMMAND ${CMAKE_COMMAND} -E env GOPATH=${GOPATH} CGO_ENABLED=0
          ${CMAKE_Go_COMPILER} build -o ${CMAKE_CURRENT_BINARY_DIR}/ton-webhooks .
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  BYPRODUCTS ${CMAKE_CURRENT_BINARY_DIR}/ton-webhooks
  VERBATIM)
install(PROGRAMS ${CMAKE_CURRENT_BINARY_DIR}/ton-webhooks DESTINATION bin)
