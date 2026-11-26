package srt

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/mediacommon/v2/pkg/formats/mpegts"
	tscodecs "github.com/bluenviron/mediacommon/v2/pkg/formats/mpegts/codecs"
	srt "github.com/datarhei/gosrt"
	"github.com/stretchr/testify/require"

	"github.com/bluenviron/mediamtx/internal/auth"
	"github.com/bluenviron/mediamtx/internal/conf"
	"github.com/bluenviron/mediamtx/internal/defs"
	"github.com/bluenviron/mediamtx/internal/externalcmd"
	"github.com/bluenviron/mediamtx/internal/stream"
	"github.com/bluenviron/mediamtx/internal/test"
	"github.com/bluenviron/mediamtx/internal/unit"
)

func TestServerListenError(t *testing.T) {
	for _, mode := range []string{"error", "close", "close during callback"} {
		t.Run(mode, func(t *testing.T) {
			received := make(chan error, 1)
			s := &Server{
				Address:           "127.0.0.1:0",
				ReadTimeout:       conf.Duration(time.Second),
				WriteTimeout:      conf.Duration(time.Second),
				UDPMaxPayloadSize: 1472,
				Parent: &test.ServerParent{
					OnFatalErrorImpl: func(ctx context.Context, err error) {
						received <- err
						if mode == "close during callback" {
							<-ctx.Done()
						}
					},
				},
			}
			require.NoError(t, s.Initialize())
			t.Cleanup(s.Close)

			if mode != "close" {
				s.ln.Close()
				select {
				case err := <-received:
					require.Error(t, err)
				case <-time.After(3 * time.Second):
					t.Fatal("listener error not reported")
				}
			}

			closed := make(chan struct{})
			go func() {
				s.Close()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(3 * time.Second):
				t.Fatal("server close blocked")
			}
			select {
			case err := <-received:
				t.Fatalf("unexpected listener error during close: %v", err)
			default:
			}
		})
	}
}

type dummyPath struct {
	pathConf *conf.Path
}

func (p *dummyPath) Name() string {
	return "teststream"
}

func (p *dummyPath) SafeConf() *conf.Path {
	if p.pathConf != nil {
		return p.pathConf
	}
	return &conf.Path{}
}

func (p *dummyPath) ExternalCmdEnv() externalcmd.Environment {
	return externalcmd.Environment{}
}

func (p *dummyPath) RemovePublisher(_ defs.PathRemovePublisherReq) {
}

func (p *dummyPath) RemoveReader(_ defs.PathRemoveReaderReq) {
}

func TestServerReadExpiration(t *testing.T) {
	desc := &description.Session{Medias: []*description.Media{test.MediaH264}}
	strm := &stream.Stream{
		OrigDesc:          desc,
		WriteQueueSize:    512,
		RTPMaxPayloadSize: 1450,
		Parent:            test.NilLogger,
	}
	require.NoError(t, strm.Initialize())

	pathManager := &test.PathManager{
		AddReaderImpl: func(_ defs.PathAddReaderReq) (*defs.PathAddReaderRes, error) {
			expiresAt := time.Now().Add(time.Second)
			return &defs.PathAddReaderRes{
				Path:    &dummyPath{},
				Stream:  strm,
				AuthRes: &auth.Result{ExpiresAt: &expiresAt},
			}, nil
		},
	}
	s := &Server{
		Address:           "127.0.0.1:8890",
		ReadTimeout:       conf.Duration(10 * time.Second),
		WriteTimeout:      conf.Duration(10 * time.Second),
		UDPMaxPayloadSize: 1472,
		PathManager:       pathManager,
		Parent:            test.NilLogger,
	}
	require.NoError(t, s.Initialize())
	defer s.Close()

	srtConf := srt.DefaultConfig()
	address, err := srtConf.UnmarshalURL("srt://127.0.0.1:8890?streamid=read:teststream")
	require.NoError(t, err)
	require.NoError(t, srtConf.Validate())
	reader, err := srt.Dial("srt", address, srtConf)
	require.NoError(t, err)
	defer reader.Close()

	require.Eventually(t, func() bool {
		list, listErr := s.APIConnsList()
		return listErr == nil && len(list.Items) == 1 && list.Items[0].State == defs.APISRTConnStateRead
	}, time.Second, 10*time.Millisecond)
	list, err := s.APIConnsList()
	require.NoError(t, err)
	require.NotNil(t, list.Items[0].ExpiresAt)
	require.Eventually(t, func() bool {
		currentList, listErr := s.APIConnsList()
		return listErr == nil && len(currentList.Items) == 0
	}, 3*time.Second, 20*time.Millisecond)
}

func TestServerPublishExpiration(t *testing.T) {
	pathManager := &test.PathManager{
		FindPathConfImpl: func(_ defs.PathFindPathConfReq) (*defs.PathFindPathConfRes, error) {
			expiresAt := time.Now().Add(time.Second)
			return &defs.PathFindPathConfRes{
				Conf:    &conf.Path{},
				AuthRes: &auth.Result{ExpiresAt: &expiresAt},
			}, nil
		},
	}
	s := &Server{
		Address:           "127.0.0.1:8890",
		ReadTimeout:       conf.Duration(10 * time.Second),
		WriteTimeout:      conf.Duration(10 * time.Second),
		UDPMaxPayloadSize: 1472,
		PathManager:       pathManager,
		Parent:            test.NilLogger,
	}
	require.NoError(t, s.Initialize())
	defer s.Close()

	srtConf := srt.DefaultConfig()
	address, err := srtConf.UnmarshalURL("srt://127.0.0.1:8890?streamid=publish:teststream")
	require.NoError(t, err)
	require.NoError(t, srtConf.Validate())
	publisher, err := srt.Dial("srt", address, srtConf)
	require.NoError(t, err)
	defer publisher.Close()

	require.Eventually(t, func() bool {
		list, listErr := s.APIConnsList()
		return listErr == nil && len(list.Items) == 1
	}, time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		list, listErr := s.APIConnsList()
		return listErr == nil && len(list.Items) == 0
	}, 3*time.Second, 20*time.Millisecond)
}

func TestServerPublishReadTimeout(t *testing.T) {
	claimServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer claimServer.Close()

	published := make(chan struct{})

	pathManager := &test.PathManager{
		FindPathConfImpl: func(_ defs.PathFindPathConfReq) (*defs.PathFindPathConfRes, error) {
			return &defs.PathFindPathConfRes{
				Conf:    &conf.Path{},
				AuthRes: &auth.Result{},
			}, nil
		},
		AddPublisherImpl: func(req defs.PathAddPublisherReq) (*defs.PathAddPublisherRes, error) {
			strm := &stream.Stream{
				OrigDesc:          req.Desc,
				WriteQueueSize:    512,
				RTPMaxPayloadSize: 1450,
				Parent:            test.NilLogger,
			}
			err := strm.Initialize()
			require.NoError(t, err)

			subStream := &stream.SubStream{
				Stream:        strm,
				UseRTPPackets: false,
			}
			err = subStream.Initialize()
			require.NoError(t, err)

			close(published)
			return &defs.PathAddPublisherRes{Path: &dummyPath{}, SubStream: subStream}, nil
		},
	}

	// readTimeout bounds each read, not the connection:
	// a publisher that keeps sending must outlive it.
	s := &Server{
		Address:                   "127.0.0.1:8890",
		ReadTimeout:               conf.Duration(1 * time.Second),
		WriteTimeout:              conf.Duration(10 * time.Second),
		UDPMaxPayloadSize:         1472,
		PublisherClaimHTTPAddress: claimServer.URL,
		PublisherClaimTimeout:     conf.Duration(time.Second),
		PathManager:               pathManager,
		Parent:                    test.NilLogger,
	}
	err := s.Initialize()
	require.NoError(t, err)
	defer s.Close()

	srtConf := srt.DefaultConfig()
	address, err := srtConf.UnmarshalURL("srt://127.0.0.1:8890?streamid=publish:teststream")
	require.NoError(t, err)
	err = srtConf.Validate()
	require.NoError(t, err)

	publisher, err := srt.Dial("srt", address, srtConf)
	require.NoError(t, err)
	defer publisher.Close()

	track := &mpegts.Track{
		Codec: &tscodecs.H264{},
	}

	bw := bufio.NewWriter(publisher)
	w := &mpegts.Writer{W: bw, Tracks: []*mpegts.Track{track}}
	err = w.Initialize()
	require.NoError(t, err)

	start := time.Now()

	for i := 0; time.Since(start) < 5*time.Duration(s.ReadTimeout)/2; i++ {
		err = w.WriteH264(track, int64(i)*3000, int64(i)*3000, [][]byte{
			test.FormatH264.SPS,
			test.FormatH264.PPS,
			{5, 1}, // IDR
		})
		require.NoError(t, err)

		err = bw.Flush()
		require.NoError(t, err)

		time.Sleep(50 * time.Millisecond)
	}

	select {
	case <-published:
	default:
		t.Fatal("publisher was not added")
	}

	list, err := s.APIConnsList()
	require.NoError(t, err)
	require.Len(t, list.Items, 1)
	require.Equal(t, defs.APISRTConnStatePublish, list.Items[0].State)
}

func TestAuthError(t *testing.T) {
	for _, ca := range []struct {
		name string
		url  string
		pm   *test.PathManager
	}{
		{
			name: "publish",
			url:  "srt://127.0.0.1:8890?streamid=publish:teststream",
			pm: &test.PathManager{
				FindPathConfImpl: func(_ defs.PathFindPathConfReq) (*defs.PathFindPathConfRes, error) {
					return nil, &auth.Error{Wrapped: fmt.Errorf("auth error")}
				},
			},
		},
		{
			name: "read",
			url:  "srt://127.0.0.1:8890?streamid=read:teststream",
			pm: &test.PathManager{
				AddReaderImpl: func(_ defs.PathAddReaderReq) (*defs.PathAddReaderRes, error) {
					return nil, &auth.Error{Wrapped: fmt.Errorf("auth error")}
				},
			},
		},
	} {
		t.Run(ca.name, func(t *testing.T) {
			s := &Server{
				Address:             "127.0.0.1:8890",
				RTSPAddress:         "",
				ReadTimeout:         conf.Duration(10 * time.Second),
				WriteTimeout:        conf.Duration(10 * time.Second),
				UDPMaxPayloadSize:   1472,
				RunOnConnect:        "",
				RunOnConnectRestart: false,
				RunOnDisconnect:     "",
				ExternalCmdPool:     nil,
				PathManager:         ca.pm,
				Parent:              test.NilLogger,
			}
			err := s.Initialize()
			require.NoError(t, err)
			defer s.Close()

			for _, rawURL := range []string{ca.url, ca.url + ":myuser:mypass:param=value"} {
				srtConf := srt.DefaultConfig()
				var address string
				address, err = srtConf.UnmarshalURL(rawURL)
				require.NoError(t, err)

				err = srtConf.Validate()
				require.NoError(t, err)

				_, err = srt.Dial("srt", address, srtConf)
				require.Error(t, err)
			}
		})
	}
}

func TestServerPublish(t *testing.T) {
	claimServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer claimServer.Close()

	externalCmdPool := &externalcmd.Pool{}
	externalCmdPool.Initialize()
	defer externalCmdPool.Close()

	var strm *stream.Stream
	var reader *stream.Reader
	defer func() {
		strm.RemoveReader(reader)
	}()
	dataReceived := make(chan struct{})
	dataReceived2 := make(chan struct{})
	n := 0

	pathManager := &test.PathManager{
		FindPathConfImpl: func(req defs.PathFindPathConfReq) (*defs.PathFindPathConfRes, error) {
			require.Equal(t, "teststream", req.AccessRequest.Name)
			require.Equal(t, "param=value", req.AccessRequest.Query)
			require.Equal(t, "myuser", req.AccessRequest.Credentials.User)
			require.Equal(t, "mypass", req.AccessRequest.Credentials.Pass)
			return &defs.PathFindPathConfRes{
				ConfigGeneration: 42,
				Conf:             &conf.Path{},
				AuthRes:          &auth.Result{User: req.AccessRequest.Credentials.User},
			}, nil
		},
		AddPublisherImpl: func(req defs.PathAddPublisherReq) (*defs.PathAddPublisherRes, error) {
			require.Equal(t, "teststream", req.AccessRequest.Name)
			require.Equal(t, "param=value", req.AccessRequest.Query)
			require.True(t, req.AccessRequest.SkipAuth)
			require.Equal(t, uint64(42), req.ExpectedConfigGeneration)

			strm = &stream.Stream{
				OrigDesc:          req.Desc,
				WriteQueueSize:    512,
				RTPMaxPayloadSize: 1450,
				Parent:            test.NilLogger,
			}
			err := strm.Initialize()
			require.NoError(t, err)

			subStream := &stream.SubStream{
				Stream:        strm,
				UseRTPPackets: false,
			}
			err = subStream.Initialize()
			require.NoError(t, err)

			reader = &stream.Reader{Parent: test.NilLogger}

			reader.OnData(
				strm.OrigDesc.Medias[0],
				strm.OrigDesc.Medias[0].Formats[0],
				func(u *unit.Unit) error {
					switch n {
					case 0:
						require.Equal(t, unit.PayloadH264{
							test.FormatH264.SPS,
							test.FormatH264.PPS,
							{5, 1},
						}, u.Payload)
						close(dataReceived)

					case 1:
						require.Equal(t, unit.PayloadH264{
							test.FormatH264.SPS,
							test.FormatH264.PPS,
							{5, 2},
						}, u.Payload)
						close(dataReceived2)

					default:
						t.Errorf("should not happen")
					}
					n++
					return nil
				})

			strm.AddReader(reader)

			return &defs.PathAddPublisherRes{Path: &dummyPath{}, SubStream: subStream}, nil
		},
	}

	s := &Server{
		Address:                   "127.0.0.1:8890",
		MinLatency:                conf.Duration(200 * time.Millisecond),
		RTSPAddress:               "",
		ReadTimeout:               conf.Duration(10 * time.Second),
		WriteTimeout:              conf.Duration(10 * time.Second),
		UDPMaxPayloadSize:         1472,
		RunOnConnect:              "",
		RunOnConnectRestart:       false,
		RunOnDisconnect:           "string",
		PublisherClaimHTTPAddress: claimServer.URL,
		PublisherClaimTimeout:     conf.Duration(time.Second),
		ExternalCmdPool:           externalCmdPool,
		PathManager:               pathManager,
		Parent:                    test.NilLogger,
	}
	err := s.Initialize()
	require.NoError(t, err)
	defer s.Close()

	u := "srt://127.0.0.1:8890?streamid=publish:teststream:myuser:mypass:param=value"

	srtConf := srt.DefaultConfig()
	address, err := srtConf.UnmarshalURL(u)
	require.NoError(t, err)

	err = srtConf.Validate()
	require.NoError(t, err)

	publisher, err := srt.Dial("srt", address, srtConf)
	require.NoError(t, err)

	track := &mpegts.Track{
		Codec: &tscodecs.H264{},
	}

	bw := bufio.NewWriter(publisher)
	w := &mpegts.Writer{W: bw, Tracks: []*mpegts.Track{track}}
	err = w.Initialize()
	require.NoError(t, err)

	// the MPEG-TS muxer needs two PES packets in order to write the first one

	err = w.WriteH264(track, 0, 0, [][]byte{
		test.FormatH264.SPS,
		test.FormatH264.PPS,
		{5, 1}, // IDR
	})
	require.NoError(t, err)

	err = w.WriteH264(track, 0, 0, [][]byte{
		{5, 2}, // IDR
	})
	require.NoError(t, err)

	err = bw.Flush()
	require.NoError(t, err)

	<-dataReceived

	list, err := s.APIConnsList()
	require.NoError(t, err)
	require.Equal(t, uint64(200), list.Items[0].MsReceiveTsbPdDelay)
	require.Equal(t, &defs.APISRTConnList{ //nolint:dupl
		Items: []defs.APISRTConn{
			{
				ID:                            list.Items[0].ID,
				Created:                       list.Items[0].Created,
				RemoteAddr:                    list.Items[0].RemoteAddr,
				State:                         "publish",
				Path:                          "teststream",
				Query:                         "param=value",
				User:                          "myuser",
				PacketsSent:                   list.Items[0].PacketsSent,
				PacketsReceived:               list.Items[0].PacketsReceived,
				PacketsSentUnique:             list.Items[0].PacketsSentUnique,
				PacketsReceivedUnique:         list.Items[0].PacketsReceivedUnique,
				PacketsSendLoss:               list.Items[0].PacketsSendLoss,
				PacketsReceivedLoss:           list.Items[0].PacketsReceivedLoss,
				PacketsRetrans:                list.Items[0].PacketsRetrans,
				PacketsReceivedRetrans:        list.Items[0].PacketsReceivedRetrans,
				PacketsSentACK:                list.Items[0].PacketsSentACK,
				PacketsReceivedACK:            list.Items[0].PacketsReceivedACK,
				PacketsSentNAK:                list.Items[0].PacketsSentNAK,
				PacketsReceivedNAK:            list.Items[0].PacketsReceivedNAK,
				PacketsSentKM:                 list.Items[0].PacketsSentKM,
				PacketsReceivedKM:             list.Items[0].PacketsReceivedKM,
				UsSndDuration:                 list.Items[0].UsSndDuration,
				PacketsReceivedBelated:        list.Items[0].PacketsReceivedBelated,
				PacketsSendDrop:               list.Items[0].PacketsSendDrop,
				PacketsReceivedDrop:           list.Items[0].PacketsReceivedDrop,
				PacketsReceivedUndecrypt:      list.Items[0].PacketsReceivedUndecrypt,
				BytesReceived:                 list.Items[0].BytesReceived,
				BytesSent:                     list.Items[0].BytesSent,
				BytesSentUnique:               list.Items[0].BytesSentUnique,
				BytesReceivedUnique:           list.Items[0].BytesReceivedUnique,
				BytesReceivedLoss:             list.Items[0].BytesReceivedLoss,
				BytesRetrans:                  list.Items[0].BytesRetrans,
				BytesReceivedRetrans:          list.Items[0].BytesReceivedRetrans,
				BytesReceivedBelated:          list.Items[0].BytesReceivedBelated,
				BytesSendDrop:                 list.Items[0].BytesSendDrop,
				BytesReceivedDrop:             list.Items[0].BytesReceivedDrop,
				BytesReceivedUndecrypt:        list.Items[0].BytesReceivedUndecrypt,
				OutboundFramesDiscarded:       list.Items[0].OutboundFramesDiscarded,
				UsPacketsSendPeriod:           list.Items[0].UsPacketsSendPeriod,
				PacketsFlowWindow:             list.Items[0].PacketsFlowWindow,
				PacketsFlightSize:             list.Items[0].PacketsFlightSize,
				MsRTT:                         list.Items[0].MsRTT,
				MbpsSendRate:                  list.Items[0].MbpsSendRate,
				MbpsReceiveRate:               list.Items[0].MbpsReceiveRate,
				MbpsLinkCapacity:              list.Items[0].MbpsLinkCapacity,
				BytesAvailSendBuf:             list.Items[0].BytesAvailSendBuf,
				BytesAvailReceiveBuf:          list.Items[0].BytesAvailReceiveBuf,
				MbpsMaxBW:                     list.Items[0].MbpsMaxBW,
				ByteMSS:                       list.Items[0].ByteMSS,
				PacketsSendBuf:                list.Items[0].PacketsSendBuf,
				BytesSendBuf:                  list.Items[0].BytesSendBuf,
				MsSendBuf:                     list.Items[0].MsSendBuf,
				MsSendTsbPdDelay:              list.Items[0].MsSendTsbPdDelay,
				PacketsReceiveBuf:             list.Items[0].PacketsReceiveBuf,
				BytesReceiveBuf:               list.Items[0].BytesReceiveBuf,
				MsReceiveBuf:                  list.Items[0].MsReceiveBuf,
				MsReceiveTsbPdDelay:           list.Items[0].MsReceiveTsbPdDelay,
				PacketsReorderTolerance:       list.Items[0].PacketsReorderTolerance,
				PacketsReceivedAvgBelatedTime: list.Items[0].PacketsReceivedAvgBelatedTime,
				PacketsSendLossRate:           list.Items[0].PacketsSendLossRate,
				PacketsReceivedLossRate:       list.Items[0].PacketsReceivedLossRate,
			},
		},
	}, list)

	// the second PES is written after writer is closed
	publisher.Close()
	<-dataReceived2
}

func TestServerRead(t *testing.T) {
	externalCmdPool := &externalcmd.Pool{}
	externalCmdPool.Initialize()
	defer externalCmdPool.Close()

	desc := &description.Session{Medias: []*description.Media{test.MediaH264}}

	strm := &stream.Stream{
		OrigDesc:          desc,
		WriteQueueSize:    512,
		RTPMaxPayloadSize: 1450,
		Parent:            test.NilLogger,
	}
	err := strm.Initialize()
	require.NoError(t, err)

	subStream := &stream.SubStream{
		Stream:        strm,
		UseRTPPackets: false,
	}
	err = subStream.Initialize()
	require.NoError(t, err)

	pathManager := &test.PathManager{
		AddReaderImpl: func(req defs.PathAddReaderReq) (*defs.PathAddReaderRes, error) {
			require.Equal(t, "teststream", req.AccessRequest.Name)
			require.Equal(t, "param=value", req.AccessRequest.Query)
			require.Equal(t, "myuser", req.AccessRequest.Credentials.User)
			require.Equal(t, "mypass", req.AccessRequest.Credentials.Pass)
			return &defs.PathAddReaderRes{
				Path:    &dummyPath{},
				AuthRes: &auth.Result{User: req.AccessRequest.Credentials.User},
				Stream:  strm,
			}, nil
		},
	}

	s := &Server{
		Address:             "127.0.0.1:8890",
		RTSPAddress:         "",
		ReadTimeout:         conf.Duration(10 * time.Second),
		WriteTimeout:        conf.Duration(10 * time.Second),
		UDPMaxPayloadSize:   1472,
		RunOnConnect:        "",
		RunOnConnectRestart: false,
		RunOnDisconnect:     "string",
		ExternalCmdPool:     externalCmdPool,
		PathManager:         pathManager,
		Parent:              test.NilLogger,
	}
	err = s.Initialize()
	require.NoError(t, err)
	defer s.Close()

	u := "srt://127.0.0.1:8890?streamid=read:teststream:myuser:mypass:param=value&latency=20"

	srtConf := srt.DefaultConfig()
	address, err := srtConf.UnmarshalURL(u)
	require.NoError(t, err)

	err = srtConf.Validate()
	require.NoError(t, err)

	reader, err := srt.Dial("srt", address, srtConf)
	require.NoError(t, err)
	defer reader.Close()

	strm.WaitForReaders()

	subStream.WriteUnit(desc.Medias[0], desc.Medias[0].Formats[0], &unit.Unit{
		NTP: time.Time{},
		Payload: unit.PayloadH264{
			{5, 1}, // IDR
		},
	})

	r := &mpegts.Reader{R: reader}
	err = r.Initialize()
	require.NoError(t, err)

	require.Equal(t, []*mpegts.Track{{
		PID:   256,
		Codec: &tscodecs.H264{},
	}}, r.Tracks())

	received := false

	r.OnDataH264(r.Tracks()[0], func(pts int64, dts int64, au [][]byte) error {
		require.Equal(t, int64(0), pts)
		require.Equal(t, int64(0), dts)
		require.Equal(t, [][]byte{
			test.FormatH264.SPS,
			test.FormatH264.PPS,
			{0x05, 1},
		}, au)
		received = true
		return nil
	})

	subStream.WriteUnit(desc.Medias[0], desc.Medias[0].Formats[0], &unit.Unit{
		NTP: time.Time{},
		Payload: unit.PayloadH264{
			{5, 2},
		},
	})

	for {
		err = r.Read()
		require.NoError(t, err)
		if received {
			break
		}
	}

	list, err := s.APIConnsList()
	require.NoError(t, err)
	require.Equal(t, uint64(20), list.Items[0].MsSendTsbPdDelay)
	require.Equal(t, &defs.APISRTConnList{ //nolint:dupl
		Items: []defs.APISRTConn{
			{
				ID:                            list.Items[0].ID,
				Created:                       list.Items[0].Created,
				RemoteAddr:                    list.Items[0].RemoteAddr,
				State:                         "read",
				Path:                          "teststream",
				Query:                         "param=value",
				User:                          "myuser",
				PacketsSent:                   list.Items[0].PacketsSent,
				PacketsReceived:               list.Items[0].PacketsReceived,
				PacketsSentUnique:             list.Items[0].PacketsSentUnique,
				PacketsReceivedUnique:         list.Items[0].PacketsReceivedUnique,
				PacketsSendLoss:               list.Items[0].PacketsSendLoss,
				PacketsReceivedLoss:           list.Items[0].PacketsReceivedLoss,
				PacketsRetrans:                list.Items[0].PacketsRetrans,
				PacketsReceivedRetrans:        list.Items[0].PacketsReceivedRetrans,
				PacketsSentACK:                list.Items[0].PacketsSentACK,
				PacketsReceivedACK:            list.Items[0].PacketsReceivedACK,
				PacketsSentNAK:                list.Items[0].PacketsSentNAK,
				PacketsReceivedNAK:            list.Items[0].PacketsReceivedNAK,
				PacketsSentKM:                 list.Items[0].PacketsSentKM,
				PacketsReceivedKM:             list.Items[0].PacketsReceivedKM,
				UsSndDuration:                 list.Items[0].UsSndDuration,
				PacketsReceivedBelated:        list.Items[0].PacketsReceivedBelated,
				PacketsSendDrop:               list.Items[0].PacketsSendDrop,
				PacketsReceivedDrop:           list.Items[0].PacketsReceivedDrop,
				PacketsReceivedUndecrypt:      list.Items[0].PacketsReceivedUndecrypt,
				BytesReceived:                 list.Items[0].BytesReceived,
				BytesSent:                     list.Items[0].BytesSent,
				BytesSentUnique:               list.Items[0].BytesSentUnique,
				BytesReceivedUnique:           list.Items[0].BytesReceivedUnique,
				BytesReceivedLoss:             list.Items[0].BytesReceivedLoss,
				BytesRetrans:                  list.Items[0].BytesRetrans,
				BytesReceivedRetrans:          list.Items[0].BytesReceivedRetrans,
				BytesReceivedBelated:          list.Items[0].BytesReceivedBelated,
				BytesSendDrop:                 list.Items[0].BytesSendDrop,
				BytesReceivedDrop:             list.Items[0].BytesReceivedDrop,
				BytesReceivedUndecrypt:        list.Items[0].BytesReceivedUndecrypt,
				UsPacketsSendPeriod:           list.Items[0].UsPacketsSendPeriod,
				PacketsFlowWindow:             list.Items[0].PacketsFlowWindow,
				PacketsFlightSize:             list.Items[0].PacketsFlightSize,
				MsRTT:                         list.Items[0].MsRTT,
				MbpsSendRate:                  list.Items[0].MbpsSendRate,
				MbpsReceiveRate:               list.Items[0].MbpsReceiveRate,
				MbpsLinkCapacity:              list.Items[0].MbpsLinkCapacity,
				BytesAvailSendBuf:             list.Items[0].BytesAvailSendBuf,
				BytesAvailReceiveBuf:          list.Items[0].BytesAvailReceiveBuf,
				MbpsMaxBW:                     list.Items[0].MbpsMaxBW,
				ByteMSS:                       list.Items[0].ByteMSS,
				PacketsSendBuf:                list.Items[0].PacketsSendBuf,
				BytesSendBuf:                  list.Items[0].BytesSendBuf,
				MsSendBuf:                     list.Items[0].MsSendBuf,
				MsSendTsbPdDelay:              list.Items[0].MsSendTsbPdDelay,
				PacketsReceiveBuf:             list.Items[0].PacketsReceiveBuf,
				BytesReceiveBuf:               list.Items[0].BytesReceiveBuf,
				MsReceiveBuf:                  list.Items[0].MsReceiveBuf,
				MsReceiveTsbPdDelay:           list.Items[0].MsReceiveTsbPdDelay,
				PacketsReorderTolerance:       list.Items[0].PacketsReorderTolerance,
				PacketsReceivedAvgBelatedTime: list.Items[0].PacketsReceivedAvgBelatedTime,
				PacketsSendLossRate:           list.Items[0].PacketsSendLossRate,
				PacketsReceivedLossRate:       list.Items[0].PacketsReceivedLossRate,
			},
		},
	}, list)
}

func TestServerPublishMinLatency(t *testing.T) {
	claimServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer claimServer.Close()

	// both clients request gosrt's default latency, 120ms.
	for _, ca := range []struct {
		name        string
		minLatency  time.Duration
		pathLatency time.Duration
		publisher   uint64
		reader      uint64
	}{
		{
			name:        "path above server",
			minLatency:  120 * time.Millisecond,
			pathLatency: 500 * time.Millisecond,
			publisher:   500,
			reader:      120,
		},
		{
			name:        "server above path",
			minLatency:  300 * time.Millisecond,
			pathLatency: 200 * time.Millisecond,
			publisher:   300,
			reader:      300,
		},
		{
			name:        "path unset",
			minLatency:  120 * time.Millisecond,
			pathLatency: 0,
			publisher:   120,
			reader:      120,
		},
	} {
		t.Run(ca.name, func(t *testing.T) {
			pathConf := &conf.Path{SRTPublishMinLatency: conf.Duration(ca.pathLatency)}

			readStrm := &stream.Stream{
				OrigDesc:          &description.Session{Medias: []*description.Media{test.MediaH264}},
				WriteQueueSize:    512,
				RTPMaxPayloadSize: 1450,
				Parent:            test.NilLogger,
			}
			err := readStrm.Initialize()
			require.NoError(t, err)
			defer readStrm.Close()

			published := make(chan struct{})

			pathManager := &test.PathManager{
				FindPathConfImpl: func(_ defs.PathFindPathConfReq) (*defs.PathFindPathConfRes, error) {
					return &defs.PathFindPathConfRes{
						Conf:    pathConf,
						AuthRes: &auth.Result{},
					}, nil
				},
				AddPublisherImpl: func(req defs.PathAddPublisherReq) (*defs.PathAddPublisherRes, error) {
					strm := &stream.Stream{
						OrigDesc:          req.Desc,
						WriteQueueSize:    512,
						RTPMaxPayloadSize: 1450,
						Parent:            test.NilLogger,
					}
					err2 := strm.Initialize()
					require.NoError(t, err2)

					subStream := &stream.SubStream{
						Stream:        strm,
						UseRTPPackets: false,
					}
					err2 = subStream.Initialize()
					require.NoError(t, err2)

					close(published)
					return &defs.PathAddPublisherRes{Path: &dummyPath{pathConf: pathConf}, SubStream: subStream}, nil
				},
				AddReaderImpl: func(_ defs.PathAddReaderReq) (*defs.PathAddReaderRes, error) {
					return &defs.PathAddReaderRes{
						Path:    &dummyPath{pathConf: pathConf},
						AuthRes: &auth.Result{},
						Stream:  readStrm,
					}, nil
				},
			}

			s := &Server{
				Address:                   "127.0.0.1:8890",
				MinLatency:                conf.Duration(ca.minLatency),
				ReadTimeout:               conf.Duration(10 * time.Second),
				WriteTimeout:              conf.Duration(10 * time.Second),
				UDPMaxPayloadSize:         1472,
				PublisherClaimHTTPAddress: claimServer.URL,
				PublisherClaimTimeout:     conf.Duration(time.Second),
				PathManager:               pathManager,
				Parent:                    test.NilLogger,
			}
			err = s.Initialize()
			require.NoError(t, err)
			defer s.Close()

			srtConf := srt.DefaultConfig()
			address, err := srtConf.UnmarshalURL("srt://127.0.0.1:8890?streamid=publish:teststream")
			require.NoError(t, err)
			err = srtConf.Validate()
			require.NoError(t, err)

			publisher, err := srt.Dial("srt", address, srtConf)
			require.NoError(t, err)
			defer publisher.Close()

			track := &mpegts.Track{
				Codec: &tscodecs.H264{},
			}

			bw := bufio.NewWriter(publisher)
			w := &mpegts.Writer{W: bw, Tracks: []*mpegts.Track{track}}
			err = w.Initialize()
			require.NoError(t, err)

			// the MPEG-TS muxer needs two PES packets in order to write the first one

			err = w.WriteH264(track, 0, 0, [][]byte{
				test.FormatH264.SPS,
				test.FormatH264.PPS,
				{5, 1}, // IDR
			})
			require.NoError(t, err)

			err = w.WriteH264(track, 0, 0, [][]byte{
				{5, 2}, // IDR
			})
			require.NoError(t, err)

			err = bw.Flush()
			require.NoError(t, err)

			select {
			case <-published:
			case <-time.After(5 * time.Second):
				t.Fatal("publisher was not added")
			}

			srtConf = srt.DefaultConfig()
			address, err = srtConf.UnmarshalURL("srt://127.0.0.1:8890?streamid=read:teststream")
			require.NoError(t, err)
			err = srtConf.Validate()
			require.NoError(t, err)

			reader, err := srt.Dial("srt", address, srtConf)
			require.NoError(t, err)
			defer reader.Close()

			require.Eventually(t, func() bool {
				list, err2 := s.APIConnsList()
				return err2 == nil &&
					len(list.Items) == 2 &&
					list.Items[0].State == defs.APISRTConnStatePublish &&
					list.Items[1].State == defs.APISRTConnStateRead
			}, 5*time.Second, 10*time.Millisecond)

			list, err := s.APIConnsList()
			require.NoError(t, err)

			require.Equal(t, ca.publisher, list.Items[0].MsReceiveTsbPdDelay)
			require.Equal(t, ca.reader, list.Items[1].MsReceiveTsbPdDelay)
			require.Equal(t, ca.reader, list.Items[1].MsSendTsbPdDelay)
		})
	}
}

// listenerUDPConn extracts the underlying *net.UDPConn from a gosrt.Listener
// by reaching through the unexported *listener → *packetConn → PacketConn chain.
func listenerUDPConn(ln srt.Listener) *net.UDPConn {
	v := reflect.ValueOf(ln).Elem()
	pcPtr := *(*unsafe.Pointer)(unsafe.Pointer(v.FieldByName("pc").UnsafeAddr()))

	// packetConn's first field is net.PacketConn (exported)
	pktConnField := reflect.NewAt(
		reflect.StructOf([]reflect.StructField{
			{Name: "PacketConn", Type: reflect.TypeOf((*net.PacketConn)(nil)).Elem()},
		}),
		pcPtr,
	).Elem().Field(0).Interface().(net.PacketConn)

	return pktConnField.(*net.UDPConn)
}

func TestUDPBufferSize(t *testing.T) {
	for _, mode := range []string{"read", "write", "both"} {
		t.Run(mode, func(t *testing.T) {
			externalCmdPool := &externalcmd.Pool{}
			externalCmdPool.Initialize()
			defer externalCmdPool.Close()

			bufSize := uint(106496)

			s := &Server{
				Address:           "127.0.0.1:0",
				ReadTimeout:       conf.Duration(10 * time.Second),
				WriteTimeout:      conf.Duration(10 * time.Second),
				UDPMaxPayloadSize: 1472,
				ExternalCmdPool:   externalCmdPool,
				PathManager:       &test.PathManager{},
				Parent:            test.NilLogger,
			}
			if mode != "write" {
				s.UDPReadBufferSize = bufSize
			}
			if mode != "read" {
				s.UDPWriteBufferSize = bufSize
			}
			err := s.Initialize()
			require.NoError(t, err)
			defer s.Close()

			// Verify the kernel buffer sizes were increased.
			udpConn := listenerUDPConn(s.ln)
			raw, err := udpConn.SyscallConn()
			require.NoError(t, err)

			for _, option := range []int{syscall.SO_RCVBUF, syscall.SO_SNDBUF} {
				if (option == syscall.SO_RCVBUF && mode == "write") ||
					(option == syscall.SO_SNDBUF && mode == "read") {
					continue
				}
				var kernelBuf int
				var opErr error
				err = raw.Control(func(fd uintptr) {
					kernelBuf, opErr = syscall.GetsockoptInt(rawSocket(fd), syscall.SOL_SOCKET, option)
				})
				require.NoError(t, err)
				require.NoError(t, opErr)

				// Linux doubles the value passed to setsockopt.
				require.GreaterOrEqual(t, kernelBuf, int(bufSize))
			}
		})
	}
}
