package controller

import (
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/gin-gonic/gin"
)

// ReloadSystem forces an immediate in-process reload of database options,
// JS plugins (task/provider/request), channel cache, pricing metadata, and
// authorization policy without restarting the server process.
func ReloadSystem(c *gin.Context) {
	reloaded := make([]string, 0, 5)

	if err := model.LoadOptionsFromDatabase(); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"success": false,
			"message": "failed to reload options: " + err.Error(),
		})
		return
	}
	reloaded = append(reloaded, "options")

	if err := SyncTaskPluginsOnceContext(c.Request.Context()); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"success": false,
			"message": "failed to reload task plugins: " + err.Error(),
		})
		return
	}
	reloaded = append(reloaded, "plugins")

	model.InitChannelCache()
	reloaded = append(reloaded, "channels")

	model.RefreshPricing()
	reloaded = append(reloaded, "pricing")

	if err := authz.ReloadPolicy(); err != nil {
		if !strings.Contains(err.Error(), "not initialized") {
			c.JSON(http.StatusInternalServerError, gin.H{
				"success": false,
				"message": "failed to reload authz policy: " + err.Error(),
			})
			return
		}
	} else {
		reloaded = append(reloaded, "authz")
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data": gin.H{
			"reloaded": reloaded,
		},
	})
}
