package tcp

import (
	"encoding/hex"
	"fmt"
	"net"
)


func (s *tcpSuite) TestApiVersion_HappyPath(){
	tests := []struct {
		name string
		request           string
		expectResponse           string
	}{
		{
			name: "all api version",
			request: "00000026001200044c49ac83000c6b61666b612d746573746572000a6b61666b612d636c6904302e3100",
			expectResponse: "000000214c49ac830000040001000000100000120000000400004b00000000000000000000",
		},
		{
			name: "wrong api version",
			request: "00000026001204f90978c222000c6b61666b612d746573746572000a6b61666b612d636c6904302e3100",
			expectResponse: "0000000c0978c2220023010000000000",
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			conn, err := net.Dial("tcp", fmt.Sprintf(":%d", s.port))
			s.NoError(err)

			defer conn.Close()


			bytes, err := hex.DecodeString(tt.request)
			s.NoError(err)

			_, err = conn.Write([]byte(bytes))
			s.NoError(err)

			req := s.readRequest(conn)

			expectBytes, err := hex.DecodeString(tt.expectResponse)
			s.Equal(expectBytes, req)
		})
	}
}