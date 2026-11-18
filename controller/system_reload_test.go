package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestAdminAPITokenAndSystemReload(t *testing.T) {
	gin.SetMode(gin.TestMode)
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	common.RedisEnabled = false

	dbName := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	db, err := gorm.Open(sqlite.Open("file:"+dbName+"?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	prevDB, prevLogDB, prevMemory := model.DB, model.LOG_DB, common.MemoryCacheEnabled
	model.DB, model.LOG_DB, common.MemoryCacheEnabled = db, db, true
	t.Cleanup(func() {
		model.DB, model.LOG_DB, common.MemoryCacheEnabled = prevDB, prevLogDB, prevMemory
	})

	require.NoError(t, db.AutoMigrate(&model.Option{}, &model.Channel{}, &model.Ability{}, &model.TaskPlugin{}, &model.User{}, &model.Model{}, &model.Vendor{}, &model.CasbinRule{}, &model.AuthzRole{}, &model.AuditLog{}))
	ratio_setting.InitRatioSettings()
	require.NoError(t, authz.Init(db))

	t.Setenv("ADMIN_API_TOKEN", "bootstrap-admin-token-123456")

	engine := gin.New()
	engine.POST("/api/system/reload", middleware.RootAuth(), middleware.DisableCache(), ReloadSystem)

	// Missing auth -> 401
	unauth := httptest.NewRecorder()
	engine.ServeHTTP(unauth, httptest.NewRequest(http.MethodPost, "/api/system/reload", nil))
	assert.Equal(t, http.StatusUnauthorized, unauth.Code)

	// Wrong bearer -> 401
	wrong := httptest.NewRecorder()
	wrongReq := httptest.NewRequest(http.MethodPost, "/api/system/reload", nil)
	wrongReq.Header.Set("Authorization", "Bearer wrong-token")
	engine.ServeHTTP(wrong, wrongReq)
	assert.Equal(t, http.StatusUnauthorized, wrong.Code)

	// Seed DB directly with a channel + ability row while memory cache has nothing yet.
	model.InitChannelCache()
	missingCh, err := model.GetRandomSatisfiedChannel("default", "reload-test-model", 0, nil)
	require.NoError(t, err)
	require.Nil(t, missingCh)

	require.NoError(t, db.Create(&model.Channel{
		Id:     77,
		Name:   "hot-reloaded-channel",
		Type:   constant.ChannelTypeOpenAI,
		Status: common.ChannelStatusEnabled,
		Group:  "default",
		Models: "reload-test-model",
		Key:    "sk-test",
	}).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group:     "default",
		Model:     "reload-test-model",
		ChannelId: 77,
		Enabled:   true,
	}).Error)

	// Valid ADMIN_API_TOKEN -> 200 and refreshes channel cache in memory without restart.
	okRec := httptest.NewRecorder()
	okReq := httptest.NewRequest(http.MethodPost, "/api/system/reload", nil)
	okReq.Header.Set("Authorization", "Bearer bootstrap-admin-token-123456")
	engine.ServeHTTP(okRec, okReq)
	require.Equal(t, http.StatusOK, okRec.Code, okRec.Body.String())
	assert.Contains(t, okRec.Body.String(), `"success":true`)
	assert.Contains(t, okRec.Body.String(), `"channels"`)
	assert.Contains(t, okRec.Body.String(), `"authz"`)

	ch, err := model.GetRandomSatisfiedChannel("default", "reload-test-model", 0, nil)
	require.NoError(t, err)
	require.NotNil(t, ch)
	assert.Equal(t, 77, ch.Id)
}
