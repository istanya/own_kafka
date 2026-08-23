package tcp

import (
	"encoding/hex"
	"fmt"
	"net"
)

func (s *tcpSuite) TestFetch(){
	tests := []struct {
		name string
		request           string
		expectResponse           string
	}{
		{
			name: "fetch with no topic",
			request: "00000030000100104fd5ef36000c6b61666b612d74657374657200000001f4000000017fffffff00000000000000000001010100",
			expectResponse: "000000114fd5ef3600000000000000000000000100",
		},
		{
			name: "fetch with an unknown topic",
			request: "00000063000100104329ad9e000c6b61666b612d74657374657200000001f4000000017fffffff0000000000000000000271a59a5189684f8b937e0000000007c40200000000ffffffff0000000000000000ffffffffffffffffffffffff7fffffff0000010100",
			expectResponse: "0000004d4329ad9e00000000000000000000000271a59a5189684f8b937e0000000007c4020000000000640000000000000000000000000000000000000000000000000000000000000000000000000000",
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