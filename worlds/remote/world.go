// Package remoteworld serves a World to another process over HTTP, and is the
// World of the process that uses it.
//
// A process plays one or more of three roles: the World, which stores runs
// and queues their deliveries; the executor, which runs the deliveries; and
// the client, which starts runs and reads them. The process that holds a World
// serves it with Serve. An app that can't hold the World's credentials or
// libraries reaches it through Connect:
//
//	client := rpc.NewClient("https://workflows.internal/v1/workflow")
//	world, err := remoteworld.Connect(ctx, client, remoteworld.Config{PublicURL: "https://app.example.com"})
//	if err != nil {
//		return err
//	}
//
// An app that executes its own runs also serves the deliveries the server's
// Executor posts to it, and its webhooks, whose URLs are made under
// Config.PublicURL:
//
//	mux.Handle(worldkit.BasePath, remoteworld.Handler(world, workflow.Registered()))
package remoteworld

import (
	"cmp"
	"context"
	"fmt"
	"os"

	"github.com/eriicafes/go-workflow/internal/appurl"
	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

// Config describes the app a World runs in. The rpc.Client given to Connect
// holds how to reach the server.
type Config struct {
	// PublicURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// WORKFLOW_PUBLIC_URL. Flow requires one of them, since the server can't
	// infer the URL. An app that executes no deliveries needs neither.
	PublicURL string
	// DeploymentID is the deployment this process runs, such as its image
	// tag or commit, which the runs it starts record. It defaults to
	// WORKFLOW_REMOTE_DEPLOYMENT_ID, and without either the World reports
	// the server's deployment.
	DeploymentID string
}

// World is a World that a server serves over HTTP: the server's
// rpc.Client, and what the handshake reported of the server's World.
type World struct {
	*rpc.Client
	publicURL    string
	spec         worlds.Spec
	deploymentID string
}

var (
	_ worlds.World                     = (*World)(nil)
	_ worlds.EncryptionKeys            = (*World)(nil)
	_ worlds.Environments              = (*World)(nil)
	_ worlds.RegionalRunIDs            = (*World)(nil)
	_ worlds.LatestDeployments         = (*World)(nil)
	_ worlds.EventsSubscriber          = (*World)(nil)
	_ worlds.Locks                     = (*World)(nil)
	_ worlds.RunReadBatches            = (*World)(nil)
	_ worlds.RunCancelBatches          = (*World)(nil)
	_ worlds.StreamWriteSessionCreator = (*World)(nil)
)

// Connect makes the handshake with the server client calls and returns its
// World. It fails when the server does not answer.
func Connect(ctx context.Context, client *rpc.Client, config Config) (*World, error) {
	publicURL, err := appurl.ConfiguredPublic(config.PublicURL)
	if err != nil {
		return nil, err
	}
	world := &World{Client: client, publicURL: publicURL, deploymentID: cmp.Or(config.DeploymentID, os.Getenv("WORKFLOW_REMOTE_DEPLOYMENT_ID"))}
	// The native core compiles while the server answers.
	nativecore.Preload()
	if world.spec, err = client.Spec(ctx); err != nil {
		return nil, fmt.Errorf("workflow/remote: connect to %s: %w", client.BaseURL(), err)
	}
	return world, nil
}

// Analytics returns the analytics of the server's World, or nil when the
// server serves none.
func (w *World) Analytics() worlds.Analytics {
	if !w.spec.Features.Analytics {
		return nil
	}
	return w.Client.Analytics()
}

// Capabilities reports the capabilities of the server's World.
func (w *World) Capabilities() worlds.Capabilities { return w.spec.Capabilities }

// Features reports the optional members of the server's World.
func (w *World) Features() worlds.Features { return w.spec.Features }

// DeploymentID returns Config.DeploymentID, or else the server's
// deployment when the handshake was made.
func (w *World) DeploymentID() string {
	if w.deploymentID != "" {
		return w.deploymentID
	}
	return w.spec.DeploymentID
}

// Environment returns the environment of the server's World, or "" when it has
// none.
func (w *World) Environment() string { return w.spec.Environment }

// SpecVersion reports the spec version of the runs the server's World
// creates.
func (w *World) SpecVersion() int { return w.spec.SpecVersion }
